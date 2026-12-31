"""Unit tests for OAuth token retention, refresh/revoke helpers, account linking, and encrypted token vault."""

import asyncio
import time
from collections.abc import Buffer, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import parse_qs, urlencode, urlsplit

import jwt
import msgspec
import pytest
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt.algorithms import RSAAlgorithm

from tests.async_helpers import wait_all_tasks_blocked
from vertebra._vertebra import HttpResponse
from vertebra.framework.auth.oauth import (
    InvalidProviderGrantError,
    MemoryOAuthTransactionStore,
    OAuthCallback,
    OAuthClient,
    OAuthContext,
    OAuthEndpoints,
    OAuthError,
    OAuthIdentity,
    OAuthProvider,
    ProviderTokenSet,
)
from vertebra.framework.auth.oauth_accounts import (
    AccountLinkError,
    MemoryOAuthAccountStore,
    OAuthAccountError,
    OAuthAccountService,
    OAuthAccountStore,
    OAuthLinkProof,
    OAuthRevocationFailure,
    OAuthTokenClient,
    UnlinkStatus,
    decode_provider_tokens,
    encode_provider_tokens,
)
from vertebra.framework.security.crypto import AESGCMSecretProtector, SecretProtectorKey
from vertebra.framework.security.events import MemorySecurityEventSink
from vertebra.framework.security.revocation import MemorySecurityEpochStore
from vertebra.utils.concurrency import TaskGroup
from vertebra.utils.serializers import decode_json, encode_json_bytes

_ISSUER = "https://idp.example"
_REDIRECT = "https://app.example/oauth/callback"
_CONTEXT = OAuthContext(binding="browser-session-1")
_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
_JWK = decode_json(RSAAlgorithm.to_jwk(_KEY.public_key()))
_NOW = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)


def _json_response(status: int, document: Any) -> HttpResponse:
    return HttpResponse(status, [("content-type", "application/json")], encode_json_bytes(document))


def _protector(*, active_version: str = "v1", retained: Sequence[SecretProtectorKey] = ()) -> AESGCMSecretProtector:
    key_byte = b"\x11" if active_version == "v1" else b"\x22"
    return AESGCMSecretProtector(
        SecretProtectorKey(key_version=active_version, key=key_byte * 32),
        retained_keys=retained,
    )


def _signed_id_token(*, nonce: str, subject: str = "sub-1", issuer: str = _ISSUER) -> str:
    claims = {
        "iss": issuer,
        "aud": "client-1",
        "sub": subject,
        "nonce": nonce,
        "email": "user@example.org",
        "email_verified": True,
        "name": "Example User",
        "iat": int(time.time()),
        "exp": int(time.time()) + 300,
    }
    return jwt.encode(claims, _KEY, algorithm="RS256", headers={"kid": "k1"})


class _OAuthHTTPStub:
    """In-process AsyncHttpRequester stub for OAuth discovery, token, refresh, and revocation endpoints."""

    def __init__(self, *, issuer: str = _ISSUER, include_revocation: bool = True) -> None:
        self.issuer = issuer
        self.include_revocation = include_revocation
        self.nonce: str | None = None
        self.refresh_status = 200
        self.refresh_response: dict[str, Any] = {
            "access_token": "rotated-access-token",
            "token_type": "Bearer",
            "refresh_token": "rotated-refresh-token",
            "expires_in": 3600,
            "scope": "openid profile email",
        }
        self.revoke_status = 200
        self.refresh_calls: list[dict[str, str]] = []
        self.revoke_calls: list[dict[str, str]] = []
        self.refresh_gate: asyncio.Event | None = None
        self.refresh_started: asyncio.Event | None = None

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | Sequence[tuple[str, str]] | None = None,
        body: Buffer | None = None,
        timeout_s: float | None = None,
    ) -> HttpResponse:
        _ = (headers, timeout_s)
        parts = urlsplit(url)
        path = parts.path
        raw_body = bytes(body) if body is not None else b""
        if path == "/.well-known/openid-configuration":
            doc: dict[str, Any] = {
                "issuer": self.issuer,
                "authorization_endpoint": f"{self.issuer}/authorize",
                "token_endpoint": f"{self.issuer}/token",
                "jwks_uri": f"{self.issuer}/keys",
                "code_challenge_methods_supported": ["S256"],
                "authorization_response_iss_parameter_supported": True,
            }
            if self.include_revocation:
                doc["revocation_endpoint"] = f"{self.issuer}/revoke"
            return _json_response(200, doc)
        if path == "/keys":
            return _json_response(200, {"keys": [dict(_JWK, kid="k1")]})
        if path == "/token":
            assert method == "POST"
            form = {key: values[0] for key, values in parse_qs(raw_body.decode()).items()}
            if form.get("grant_type") == "refresh_token":
                self.refresh_calls.append(form)
                if self.refresh_started is not None:
                    self.refresh_started.set()
                if self.refresh_gate is not None:
                    await self.refresh_gate.wait()
                return _json_response(self.refresh_status, self.refresh_response)
            assert self.nonce is not None
            return _json_response(
                200,
                {
                    "access_token": "initial-access-secret",
                    "refresh_token": "initial-refresh-secret",
                    "id_token": _signed_id_token(nonce=self.nonce, issuer=self.issuer),
                    "token_type": "Bearer",
                    "expires_in": 1800,
                    "scope": "openid email",
                },
            )
        if path == "/revoke":
            assert method == "POST"
            form = {key: values[0] for key, values in parse_qs(raw_body.decode()).items()}
            self.revoke_calls.append(form)
            return HttpResponse(self.revoke_status, [], b"")
        return HttpResponse(404, [], b"")


def _make_provider(*, discovery: bool = False, include_revocation: bool = True) -> OAuthProvider:
    endpoints = (
        None
        if discovery
        else OAuthEndpoints(
            f"{_ISSUER}/authorize",
            f"{_ISSUER}/token",
            jwks_uri=f"{_ISSUER}/keys",
            revocation_endpoint=f"{_ISSUER}/revoke" if include_revocation else None,
        )
    )
    return OAuthProvider(
        issuer=_ISSUER,
        client_id="client-1",
        redirect_uris=(_REDIRECT,),
        scopes=("openid", "email"),
        endpoints=endpoints,
        client_auth="client_secret_post",
        client_secret="top-secret-client",
    )


async def test_endpoints_revocation_validation_and_oidc_discovery_extraction() -> None:
    """OAuthEndpoints validates revocation_endpoint as HTTPS and OIDC discovery extracts it."""
    endpoints = OAuthEndpoints(
        f"{_ISSUER}/authorize",
        f"{_ISSUER}/token",
        jwks_uri=f"{_ISSUER}/keys",
        revocation_endpoint=f"{_ISSUER}/revoke",
    )
    assert endpoints.revocation_endpoint == f"{_ISSUER}/revoke"

    with pytest.raises(ValueError, match="HTTPS"):
        OAuthEndpoints(
            f"{_ISSUER}/authorize",
            f"{_ISSUER}/token",
            revocation_endpoint="http://idp.example/revoke",
        )

    stub = _OAuthHTTPStub(include_revocation=True)
    sessions: list[OAuthIdentity] = []

    async def issue(identity: OAuthIdentity, context: OAuthContext) -> str:
        _ = context
        sessions.append(identity)
        return "session-1"

    async with OAuthClient(
        {"oidc": _make_provider(discovery=True)},
        MemoryOAuthTransactionStore(),
        issue,
        client=stub,
        clock=_NOW.timestamp,
    ) as client:
        assert isinstance(client, OAuthTokenClient)
        revoked = await client.revoke_token("oidc", "tok-123", token_type_hint="refresh_token")
        assert revoked is True
        assert stub.revoke_calls == [
            {
                "token": "tok-123",
                "client_id": "client-1",
                "client_secret": "top-secret-client",
                "token_type_hint": "refresh_token",
            }
        ]


async def test_provider_token_set_repr_redaction_and_identity_tokens() -> None:
    """ProviderTokenSet and OAuthIdentity redact token secrets in repr and surface tokens on authenticate."""
    tokens = ProviderTokenSet(
        access_token="secret-access-value",
        refresh_token="secret-refresh-value",
        id_token="secret-id-value",
        expires_in=3600,
        expires_at=_NOW + timedelta(hours=1),
        scope="openid,profile email",
    )
    assert tokens.scopes == frozenset({"openid", "profile", "email"})
    rendered = repr(tokens)
    assert "secret-access-value" not in rendered
    assert "secret-refresh-value" not in rendered
    assert "secret-id-value" not in rendered
    assert "has_refresh_token=True" in rendered
    assert "has_id_token=True" in rendered

    stub = _OAuthHTTPStub()
    captured: list[OAuthIdentity] = []

    async def issue(identity: OAuthIdentity, context: OAuthContext) -> str:
        _ = context
        captured.append(identity)
        return "sess"

    async with OAuthClient(
        {"oidc": _make_provider()},
        MemoryOAuthTransactionStore(),
        issue,
        client=stub,
        clock=_NOW.timestamp,
    ) as client:
        start = await client.begin("oidc", _CONTEXT, redirect_uri=_REDIRECT)
        params = {k: v[0] for k, v in parse_qs(urlsplit(start.authorization_url).query).items()}
        stub.nonce = params["nonce"]
        callback = OAuthCallback.parse(f"{_REDIRECT}?{urlencode({'code': 'auth-code', 'state': params['state']})}")
        completion = await client.complete("oidc", callback, _CONTEXT)
        assert completion.session == "sess"

    assert len(captured) == 1
    identity = captured[0]
    assert identity.tokens is not None
    assert identity.tokens.access_token == "initial-access-secret"
    assert identity.tokens.refresh_token == "initial-refresh-secret"
    assert identity.tokens.expires_in == 1800
    assert identity.tokens.expires_at == _NOW + timedelta(seconds=1800)
    assert identity.tokens.scopes == frozenset({"openid", "email"})
    identity_repr = repr(identity)
    assert "initial-access-secret" not in identity_repr
    assert "initial-refresh-secret" not in identity_repr
    assert "has_tokens=True" in identity_repr


async def test_oauth_client_refresh_token_and_invalid_grant_and_revoke() -> None:
    """OAuthClient.refresh_token handles rotation, fallback refresh_token, invalid_grant 400, and revoke_token."""
    stub = _OAuthHTTPStub()

    async def issue(identity: OAuthIdentity, context: OAuthContext) -> str:
        _ = (identity, context)
        return "sess"

    async with OAuthClient(
        {
            "oidc": _make_provider(include_revocation=True),
            "norevoke": msgspec.structs.replace(
                _make_provider(include_revocation=False),
                redirect_uris=("https://app.example/oauth/norevoke",),
            ),
        },
        MemoryOAuthTransactionStore(),
        issue,
        client=stub,
        clock=_NOW.timestamp,
    ) as client:
        rotated = await client.refresh_token("oidc", "old-refresh", scopes=("openid", "profile"))
        assert rotated.access_token == "rotated-access-token"
        assert rotated.refresh_token == "rotated-refresh-token"
        assert rotated.expires_at == _NOW + timedelta(seconds=3600)
        assert stub.refresh_calls[0]["scope"] == "openid profile"

        stub.refresh_response = {
            "access_token": "kept-refresh-access",
            "token_type": "Bearer",
            "expires_in": 600,
        }
        kept = await client.refresh_token("oidc", "sticky-refresh")
        assert kept.access_token == "kept-refresh-access"
        assert kept.refresh_token == "sticky-refresh"

        stub.refresh_status = 400
        stub.refresh_response = {"error": "invalid_grant", "error_description": "revoked"}
        with pytest.raises(InvalidProviderGrantError):
            await client.refresh_token("oidc", "revoked-refresh")

        stub.refresh_status = 400
        stub.refresh_response = {"error": "invalid_client"}
        with pytest.raises(OAuthError) as exc_info:
            await client.refresh_token("oidc", "revoked-refresh")
        assert not isinstance(exc_info.value, InvalidProviderGrantError)

        assert await client.revoke_token("norevoke", "tok-1") is False

        stub.revoke_status = 503
        with pytest.raises(OAuthError):
            await client.revoke_token("oidc", "tok-1", token_type_hint="access_token")


def test_encrypted_token_vault_aad_binding_tamper_and_key_rotation() -> None:
    """encode_provider_tokens / decode_provider_tokens enforce AAD binding to (account_id, provider) and key rotation."""
    key_v1 = SecretProtectorKey(key_version="v1", key=b"\x11" * 32)
    key_v2 = SecretProtectorKey(key_version="v2", key=b"\x22" * 32)
    protector_v1 = AESGCMSecretProtector(key_v1)
    tokens = ProviderTokenSet(
        access_token="vault-access-secret",
        refresh_token="vault-refresh-secret",
        id_token="vault-id-secret",
        expires_in=900,
        expires_at=_NOW + timedelta(minutes=15),
        scope="openid email",
    )

    protected = encode_provider_tokens(tokens, protector_v1, account_id="acct-1", provider="github")
    assert protected.key_version == "v1"
    assert "vault-access-secret" not in repr(protected)
    assert b"vault-access-secret" not in protected.ciphertext

    decoded = decode_provider_tokens(protected, protector_v1, account_id="acct-1", provider="github")
    assert decoded == tokens

    with pytest.raises(InvalidTag):
        decode_provider_tokens(protected, protector_v1, account_id="acct-2", provider="github")

    with pytest.raises(InvalidTag):
        decode_provider_tokens(protected, protector_v1, account_id="acct-1", provider="google")

    tampered = msgspec.structs.replace(
        protected, ciphertext=bytes([protected.ciphertext[0] ^ 0xFF]) + protected.ciphertext[1:]
    )
    with pytest.raises(InvalidTag):
        decode_provider_tokens(tampered, protector_v1, account_id="acct-1", provider="github")

    protector_v2 = AESGCMSecretProtector(key_v2, retained_keys=(key_v1,))
    assert protector_v2.needs_rotation(protected) is True
    assert decode_provider_tokens(protected, protector_v2, account_id="acct-1", provider="github") == tokens

    reencrypted = encode_provider_tokens(tokens, protector_v2, account_id="acct-1", provider="github")
    assert reencrypted.key_version == "v2"
    assert protector_v2.needs_rotation(reencrypted) is False
    protector_v2_only = AESGCMSecretProtector(key_v2)
    assert decode_provider_tokens(reencrypted, protector_v2_only, account_id="acct-1", provider="github") == tokens


async def test_service_login_link_proof_validation_and_duplicate_owner_rejection() -> None:
    """OAuthAccountService enforces proof purpose/account/epoch, rejects cross-account takeover, and emits events."""
    store = MemoryOAuthAccountStore(login_method_counts={"acct-1": 1, "acct-2": 1})
    assert isinstance(store, OAuthAccountStore)
    protector = _protector()
    epoch_store = MemorySecurityEpochStore()
    sink = MemorySecurityEventSink()
    service = OAuthAccountService(
        store,
        protector=protector,
        epoch_store=epoch_store,
        event_sink=sink,
        clock=lambda: _NOW,
    )

    gh_identity = OAuthIdentity(
        issuer="https://github.com", subject="gh-42", email="dev@example.org", email_verified=True
    )
    gh_tokens = ProviderTokenSet(
        access_token="gh-access-1",
        refresh_token="gh-refresh-1",
        scope="read:user",
        expires_at=_NOW + timedelta(hours=1),
    )

    login_first = await service.login("github", gh_identity, tokens=gh_tokens)
    assert login_first.provisioned is True
    assert login_first.tokens_retained is True
    stored_on_login = await service.get_tokens(login_first.linked.account_id, "github", "gh-42")
    assert stored_on_login == gh_tokens

    login_second = await service.login("github", gh_identity)
    assert login_second.provisioned is False
    assert login_second.linked.account_id == login_first.linked.account_id

    google_identity = OAuthIdentity(issuer="https://accounts.google.com", subject="g-99")
    google_tokens = ProviderTokenSet(
        access_token="g-access-1",
        refresh_token="g-refresh-1",
        scope="openid email",
        expires_at=_NOW + timedelta(hours=1),
    )
    epoch = await epoch_store.current_epoch("acct-1")

    wrong_purpose = OAuthLinkProof(account_id="acct-1", purpose="oauth-unlink", security_epoch=epoch)
    with pytest.raises(OAuthAccountError) as exc_purpose:
        await service.link("acct-1", "google", google_identity, proof=wrong_purpose, tokens=google_tokens)
    assert exc_purpose.value.code == "oauth_invalid_link_proof"

    wrong_account = OAuthLinkProof(account_id="acct-2", purpose="oauth-link", security_epoch=epoch)
    with pytest.raises(OAuthAccountError):
        await service.link("acct-1", "google", google_identity, proof=wrong_account, tokens=google_tokens)

    stale_epoch = OAuthLinkProof(account_id="acct-1", purpose="oauth-link", security_epoch=epoch + 1)
    with pytest.raises(OAuthAccountError):
        await service.link("acct-1", "google", google_identity, proof=stale_epoch, tokens=google_tokens)

    unconsumed = OAuthLinkProof(account_id="acct-1", purpose="oauth-link", security_epoch=epoch, consumed=False)
    with pytest.raises(OAuthAccountError):
        await service.link("acct-1", "google", google_identity, proof=unconsumed, tokens=google_tokens)

    expired = OAuthLinkProof(
        account_id="acct-1",
        purpose="oauth-link",
        security_epoch=epoch,
        expires_at=_NOW - timedelta(seconds=1),
    )
    with pytest.raises(OAuthAccountError):
        await service.link("acct-1", "google", google_identity, proof=expired, tokens=google_tokens)

    valid_link_proof = OAuthLinkProof(account_id="acct-1", purpose="oauth-link", security_epoch=epoch)
    linked = await service.link("acct-1", "google", google_identity, proof=valid_link_proof, tokens=google_tokens)
    assert linked.account_id == "acct-1"
    assert linked.scopes == frozenset({"openid", "email"})
    assert await service.get_tokens("acct-1", "google", "g-99") == google_tokens
    assert await service.resolve_provider_account("acct-1", "google") == linked
    assert await service.list_for_account("acct-1") == (linked,)

    epoch_acct2 = await epoch_store.current_epoch("acct-2")
    acct2_proof = OAuthLinkProof(account_id="acct-2", purpose="oauth-link", security_epoch=epoch_acct2)
    with pytest.raises(AccountLinkError):
        await service.link("acct-2", "google", google_identity, proof=acct2_proof, tokens=google_tokens)

    upgraded_tokens = ProviderTokenSet(
        access_token="g-access-upgraded",
        refresh_token="g-refresh-upgraded",
        scope="openid email calendar.readonly",
        expires_at=_NOW + timedelta(hours=2),
    )
    upgrade_proof = OAuthLinkProof(account_id="acct-1", purpose="oauth-scope-upgrade", security_epoch=epoch)
    upgraded = await service.upgrade_scopes(
        "acct-1",
        "google",
        google_identity,
        proof=upgrade_proof,
        tokens=upgraded_tokens,
    )
    assert upgraded.scopes == frozenset({"openid", "email", "calendar.readonly"})
    stored_after_upgrade = await store.get_tokens("acct-1", "google", "g-99")
    assert stored_after_upgrade is not None
    assert stored_after_upgrade.reference.version == 2
    assert await service.get_tokens("acct-1", "google", "g-99") == upgraded_tokens

    operations = [(e.operation, e.outcome) for e in sink.events]
    assert ("oauth.account.login", "provisioned") in operations
    assert ("oauth.account.login", "success") in operations
    assert ("oauth.account.link", "success") in operations
    assert ("oauth.account.link", "conflict") in operations
    assert ("oauth.account.scope_upgrade", "success") in operations
    for event in sink.events:
        assert "gh-access-1" not in repr(event)
        assert "g-access-upgraded" not in repr(event)


async def test_service_unlink_final_method_guard_and_upstream_revocation() -> None:
    """unlink() enforces FINAL_METHOD guard, removes tokens when another method exists, and stages retries on failure."""
    stub = _OAuthHTTPStub(include_revocation=True)

    async def issue(identity: OAuthIdentity, context: OAuthContext) -> str:
        _ = (identity, context)
        return "sess"

    async with OAuthClient(
        {"oidc": _make_provider()},
        MemoryOAuthTransactionStore(),
        issue,
        client=stub,
        clock=_NOW.timestamp,
    ) as client:
        store = MemoryOAuthAccountStore()
        protector = _protector()
        sink = MemorySecurityEventSink()
        service = OAuthAccountService(
            store,
            protector=protector,
            oauth_client=client,
            event_sink=sink,
            clock=lambda: _NOW,
        )

        id_a = OAuthIdentity(issuer=_ISSUER, subject="sub-a")
        tok_a = ProviderTokenSet(access_token="acc-a", refresh_token="ref-a", scope="openid")
        outcome_login = await service.login("oidc", id_a, tokens=tok_a)
        acct_id = outcome_login.linked.account_id

        unlink_proof = OAuthLinkProof(account_id=acct_id, purpose="oauth-unlink", security_epoch=0)
        blocked = await service.unlink(acct_id, "oidc", "sub-a", proof=unlink_proof, require_remaining=True)
        assert blocked.status is UnlinkStatus.FINAL_METHOD
        assert blocked.provider_account_id is None
        assert await store.get_tokens(acct_id, "oidc", "sub-a") is not None
        assert stub.revoke_calls == []

        id_b = OAuthIdentity(issuer="https://github.com", subject="gh-b")
        link_proof = OAuthLinkProof(account_id=acct_id, purpose="oauth-link", security_epoch=0)
        await service.link(acct_id, "github", id_b, proof=link_proof)

        stub.revoke_status = 503
        unlinked = await service.unlink(acct_id, "oidc", "sub-a", proof=unlink_proof, require_remaining=True)
        assert unlinked.status is UnlinkStatus.UNLINKED
        assert unlinked.provider_account_id is not None
        assert unlinked.revocation_failed is True
        assert await store.get_tokens(acct_id, "oidc", "sub-a") is None

        retries = await service.list_revocation_retries(account_id=acct_id)
        assert len(retries) == 1
        retry = retries[0]
        assert isinstance(retry, OAuthRevocationFailure)
        assert retry.failed_token_types == frozenset({"access_token", "refresh_token"})
        assert retry.protected is not None
        assert "acc-a" not in repr(retry)
        assert "ref-a" not in repr(retry)
        recovered = decode_provider_tokens(retry.protected, protector, account_id=acct_id, provider="oidc")
        assert recovered == tok_a

        not_found = await service.unlink(acct_id, "oidc", "sub-a", proof=unlink_proof, require_remaining=False)
        assert not_found.status is UnlinkStatus.NOT_FOUND


async def test_service_single_flight_refresh_cas_invalid_grant_and_key_rotation() -> None:
    """Concurrent refresh() calls hit upstream once, rotate keys when needed, and discard tokens on invalid_grant."""
    stub = _OAuthHTTPStub(include_revocation=True)
    stub.refresh_started = asyncio.Event()
    stub.refresh_gate = asyncio.Event()

    async def issue(identity: OAuthIdentity, context: OAuthContext) -> str:
        _ = (identity, context)
        return "sess"

    async with OAuthClient(
        {"oidc": _make_provider()},
        MemoryOAuthTransactionStore(),
        issue,
        client=stub,
        clock=_NOW.timestamp,
    ) as client:
        key_v1 = SecretProtectorKey(key_version="v1", key=b"\x11" * 32)
        key_v2 = SecretProtectorKey(key_version="v2", key=b"\x22" * 32)
        protector_v1 = AESGCMSecretProtector(key_v1)
        protector_v2 = AESGCMSecretProtector(key_v2, retained_keys=(key_v1,))

        store = MemoryOAuthAccountStore(login_method_counts={"acct-1": 1})
        sink = MemorySecurityEventSink()
        seeder = OAuthAccountService(store, protector=protector_v1, oauth_client=client, clock=lambda: _NOW)
        proof = OAuthLinkProof(account_id="acct-1", purpose="oauth-link", security_epoch=0)
        initial_tokens = ProviderTokenSet(
            access_token="old-access",
            refresh_token="old-refresh",
            scope="openid email",
            expires_at=_NOW + timedelta(minutes=5),
        )
        await seeder.link(
            "acct-1", "oidc", OAuthIdentity(issuer=_ISSUER, subject="sub-1"), proof=proof, tokens=initial_tokens
        )
        stored_before = await store.get_tokens("acct-1", "oidc", "sub-1")
        assert stored_before is not None
        assert stored_before.reference.version == 1
        assert stored_before.protected.key_version == "v1"

        service = OAuthAccountService(
            store,
            protector=protector_v2,
            oauth_client=client,
            event_sink=sink,
            clock=lambda: _NOW,
        )

        async def release_when_started() -> None:
            assert stub.refresh_started is not None
            assert stub.refresh_gate is not None
            await stub.refresh_started.wait()
            await wait_all_tasks_blocked()
            stub.refresh_gate.set()

        results: list[ProviderTokenSet] = []

        async def run_refresh() -> None:
            results.append(await service.refresh("acct-1", "oidc", "sub-1"))

        async with TaskGroup() as tg:
            for _ in range(5):
                tg.start_soon(run_refresh)
            tg.start_soon(release_when_started)

        assert len(results) == 5
        assert len(stub.refresh_calls) == 1
        assert all(result.access_token == "rotated-access-token" for result in results)
        assert all(result.refresh_token == "rotated-refresh-token" for result in results)

        stored_after = await store.get_tokens("acct-1", "oidc", "sub-1")
        assert stored_after is not None
        assert stored_after.reference.version == 2
        assert stored_after.protected.key_version == "v2"
        assert protector_v2.needs_rotation(stored_after.protected) is False

        stub.refresh_started = None
        stub.refresh_gate = None
        stub.refresh_status = 400
        stub.refresh_response = {"error": "invalid_grant"}
        with pytest.raises(InvalidProviderGrantError):
            await service.refresh("acct-1", "oidc", "sub-1")
        assert await store.get_tokens("acct-1", "oidc", "sub-1") is None
        assert ("oauth.token.refresh", "reauthorization_required") in [(e.operation, e.outcome) for e in sink.events]


async def test_service_revoke_success_and_retry_staging_plus_lazy_rotation() -> None:
    """revoke() discards tokens on upstream success, stages retry on failure, and get_tokens() lazily rotates keys."""
    stub = _OAuthHTTPStub(include_revocation=True)

    async def issue(identity: OAuthIdentity, context: OAuthContext) -> str:
        _ = (identity, context)
        return "sess"

    async with OAuthClient(
        {"oidc": _make_provider()},
        MemoryOAuthTransactionStore(),
        issue,
        client=stub,
        clock=_NOW.timestamp,
    ) as client:
        key_v1 = SecretProtectorKey(key_version="v1", key=b"\x11" * 32)
        key_v2 = SecretProtectorKey(key_version="v2", key=b"\x22" * 32)
        protector_v1 = AESGCMSecretProtector(key_v1)
        protector_v2 = AESGCMSecretProtector(key_v2, retained_keys=(key_v1,))

        store = MemoryOAuthAccountStore(login_method_counts={"acct-1": 1, "acct-2": 1})
        sink = MemorySecurityEventSink()

        seeder = OAuthAccountService(store, protector=protector_v1, oauth_client=client, clock=lambda: _NOW)
        await seeder.link(
            "acct-1",
            "oidc",
            OAuthIdentity(issuer=_ISSUER, subject="sub-1"),
            proof=OAuthLinkProof(account_id="acct-1", purpose="oauth-link", security_epoch=0),
            tokens=ProviderTokenSet(access_token="acc-1", refresh_token="ref-1", scope="openid"),
        )
        await seeder.link(
            "acct-2",
            "oidc",
            OAuthIdentity(issuer=_ISSUER, subject="sub-2"),
            proof=OAuthLinkProof(account_id="acct-2", purpose="oauth-link", security_epoch=0),
            tokens=ProviderTokenSet(access_token="acc-2", refresh_token="ref-2", scope="openid"),
        )

        service = OAuthAccountService(
            store,
            protector=protector_v2,
            oauth_client=client,
            event_sink=sink,
            clock=lambda: _NOW,
        )

        decrypted = await service.get_tokens("acct-1", "oidc", "sub-1")
        assert decrypted is not None
        assert decrypted.access_token == "acc-1"
        rotated_record = await store.get_tokens("acct-1", "oidc", "sub-1")
        assert rotated_record is not None
        assert rotated_record.protected.key_version == "v2"
        assert rotated_record.reference.version == 2

        stub.revoke_status = 200
        assert await service.revoke("acct-1", "oidc", "sub-1") is True
        assert await store.get_tokens("acct-1", "oidc", "sub-1") is None
        assert await service.list_revocation_retries(account_id="acct-1") == ()
        assert await service.revoke("acct-1", "oidc", "sub-1") is False

        stub.revoke_status = 500
        assert await service.revoke("acct-2", "oidc", "sub-2") is False
        assert await store.get_tokens("acct-2", "oidc", "sub-2") is None
        retries = await service.list_revocation_retries(account_id="acct-2")
        assert len(retries) == 1
        assert retries[0].failed_token_types == frozenset({"access_token", "refresh_token"})
        assert retries[0].protected is not None
        assert (
            decode_provider_tokens(
                retries[0].protected, protector_v2, account_id="acct-2", provider="oidc"
            ).access_token
            == "acc-2"
        )

        event_pairs = [(e.operation, e.outcome) for e in sink.events]
        assert ("oauth.token.revoke", "success") in event_pairs
        assert ("oauth.token.revoke", "no_tokens") in event_pairs
        assert ("oauth.token.revoke", "retry_staged") in event_pairs


async def test_service_provision_unknown_false_and_cas_refresh_race_and_basic_auth() -> None:
    """Service rejects unknown login when provision_unknown=False, surfaces CAS race, and supports Basic auth."""
    stub = _OAuthHTTPStub(include_revocation=True)

    async def issue(identity: OAuthIdentity, context: OAuthContext) -> str:
        _ = (identity, context)
        return "sess"

    basic_provider = msgspec.structs.replace(
        _make_provider(),
        client_auth="client_secret_basic",
        client_secret="basic-secret",
    )

    async with OAuthClient(
        {"oidc": basic_provider},
        MemoryOAuthTransactionStore(),
        issue,
        client=stub,
        clock=_NOW.timestamp,
    ) as client:
        store = MemoryOAuthAccountStore(login_method_counts={"acct-1": 1})
        protector = _protector()
        sink = MemorySecurityEventSink()
        strict_service = OAuthAccountService(
            store,
            protector=protector,
            oauth_client=client,
            event_sink=sink,
            provision_unknown=False,
            clock=lambda: _NOW,
        )

        unknown = OAuthIdentity(issuer=_ISSUER, subject="unlinked-sub")
        with pytest.raises(OAuthAccountError) as exc_unknown:
            await strict_service.login("oidc", unknown)
        assert exc_unknown.value.code == "oauth_account_unknown"

        proof = OAuthLinkProof(account_id="acct-1", purpose="oauth-link", security_epoch=0)
        tokens = ProviderTokenSet(access_token="acc-r", refresh_token="ref-r", scope="openid")
        await strict_service.link("acct-1", "oidc", unknown, proof=proof, tokens=tokens)

        class _RacingStore(MemoryOAuthAccountStore):
            async def replace_tokens(
                self,
                account_id: str,
                provider: str,
                provider_subject: str,
                *,
                expected_version: int,
                protected: Any,
                scopes: frozenset[str],
                expires_at: datetime | None,
                now: datetime,
            ) -> bool:
                _ = (account_id, provider, provider_subject, expected_version, protected, scopes, expires_at, now)
                return False

        racing_store = _RacingStore(login_method_counts={"acct-1": 1})
        racing_service = OAuthAccountService(
            racing_store,
            protector=protector,
            oauth_client=client,
            event_sink=sink,
            clock=lambda: _NOW,
        )
        await racing_service.link("acct-1", "oidc", unknown, proof=proof, tokens=tokens)
        with pytest.raises(OAuthAccountError) as exc_race:
            await racing_service.refresh("acct-1", "oidc", "unlinked-sub")
        assert exc_race.value.code == "oauth_refresh_raced"
        assert ("oauth.token.refresh", "raced") in [(e.operation, e.outcome) for e in sink.events]
        assert "client_id" not in stub.refresh_calls[-1]
        assert "client_secret" not in stub.refresh_calls[-1]


async def test_service_unlink_stages_retry_when_stored_tokens_cannot_be_decrypted() -> None:
    """unlink() stages a token_decryption_failed retry and emits audit event instead of crashing on unreadable tokens."""
    stub = _OAuthHTTPStub(include_revocation=True)

    async def issue(identity: OAuthIdentity, context: OAuthContext) -> str:
        _ = (identity, context)
        return "sess"

    async with OAuthClient(
        {"oidc": _make_provider()},
        MemoryOAuthTransactionStore(),
        issue,
        client=stub,
        clock=_NOW.timestamp,
    ) as client:
        key_v1 = SecretProtectorKey(key_version="v1", key=b"\x11" * 32)
        key_v2 = SecretProtectorKey(key_version="v2", key=b"\x22" * 32)
        protector_v1 = AESGCMSecretProtector(key_v1)
        protector_v2_only = AESGCMSecretProtector(key_v2)

        store = MemoryOAuthAccountStore(login_method_counts={"acct-1": 1})
        sink = MemorySecurityEventSink()
        seeder = OAuthAccountService(store, protector=protector_v1, oauth_client=client, clock=lambda: _NOW)
        link_proof = OAuthLinkProof(account_id="acct-1", purpose="oauth-link", security_epoch=0)
        tokens = ProviderTokenSet(access_token="acc-corrupt", refresh_token="ref-corrupt", scope="openid")

        linked_unknown_key = await seeder.link(
            "acct-1",
            "oidc",
            OAuthIdentity(issuer=_ISSUER, subject="sub-unknown-key"),
            proof=link_proof,
            tokens=tokens,
        )
        linked_tampered = await seeder.link(
            "acct-1",
            "oidc",
            OAuthIdentity(issuer=_ISSUER, subject="sub-tampered"),
            proof=link_proof,
            tokens=tokens,
        )
        stored_unknown = await store.get_tokens("acct-1", "oidc", "sub-unknown-key")
        assert stored_unknown is not None

        unlink_proof = OAuthLinkProof(account_id="acct-1", purpose="oauth-unlink", security_epoch=0)
        v2_service = OAuthAccountService(
            store,
            protector=protector_v2_only,
            oauth_client=client,
            event_sink=sink,
            clock=lambda: _NOW,
        )
        outcome_unknown = await v2_service.unlink(
            "acct-1",
            "oidc",
            "sub-unknown-key",
            proof=unlink_proof,
            require_remaining=True,
        )
        assert outcome_unknown.status is UnlinkStatus.UNLINKED
        assert outcome_unknown.provider_account_id == linked_unknown_key.provider_account_id
        assert outcome_unknown.revocation_failed is True
        assert stub.revoke_calls == []

        retries_unknown = await v2_service.list_revocation_retries(account_id="acct-1")
        assert len(retries_unknown) == 1
        assert retries_unknown[0].last_error == "token_decryption_failed"
        assert retries_unknown[0].failed_token_types == frozenset({"access_token", "refresh_token"})
        assert retries_unknown[0].protected == stored_unknown.protected

        stored_tampered = await store.get_tokens("acct-1", "oidc", "sub-tampered")
        assert stored_tampered is not None
        tampered_ciphertext = (
            bytes([stored_tampered.protected.ciphertext[0] ^ 0xFF]) + stored_tampered.protected.ciphertext[1:]
        )
        corrupted_protected = msgspec.structs.replace(stored_tampered.protected, ciphertext=tampered_ciphertext)
        store._vault[linked_tampered.provider_account_id] = msgspec.structs.replace(
            stored_tampered,
            protected=corrupted_protected,
        )

        v1_service = OAuthAccountService(
            store,
            protector=protector_v1,
            oauth_client=client,
            event_sink=sink,
            clock=lambda: _NOW,
        )
        outcome_tampered = await v1_service.unlink(
            "acct-1",
            "oidc",
            "sub-tampered",
            proof=unlink_proof,
            require_remaining=True,
        )
        assert outcome_tampered.status is UnlinkStatus.UNLINKED
        assert outcome_tampered.provider_account_id == linked_tampered.provider_account_id
        assert outcome_tampered.revocation_failed is True
        assert stub.revoke_calls == []
        retries = {r.provider_account_id: r for r in await v1_service.list_revocation_retries(account_id="acct-1")}
        assert retries[linked_tampered.provider_account_id].last_error == "token_decryption_failed"
        assert retries[linked_tampered.provider_account_id].protected == corrupted_protected
        unlink_events = [e for e in sink.events if e.operation == "oauth.account.unlink"]
        assert len(unlink_events) == 2
        assert all(e.outcome == "unlinked" and e.correlation["revocation_failed"] is True for e in unlink_events)

    with pytest.raises(ValueError):
        OAuthLinkProof(account_id="acct\x7f1", purpose="oauth-link", security_epoch=0)


async def test_memory_oauth_account_store_indexed_operations_at_scale() -> None:
    """MemoryOAuthAccountStore indexes lookups, unlinks, and provisioning across 1,000 linked accounts."""
    store = MemoryOAuthAccountStore(login_method_counts={f"account-{i}": 1 for i in range(1, 501)})
    protector = AESGCMSecretProtector(SecretProtectorKey(key_version="v1", key=b"\x33" * 32))
    for i in range(1000):
        identity = OAuthIdentity(issuer=_ISSUER, subject=f"sub-{i}")
        outcome = await store.login(
            "oidc",
            identity,
            protected_tokens=protector.protect(f"tok-{i}".encode(), associated_data=b"oauth"),
            scopes=frozenset({"openid"}),
            now=_NOW,
        )
        assert outcome.provisioned is True
        assert outcome.tokens_retained is True

    target_identity = OAuthIdentity(issuer=_ISSUER, subject="sub-750")
    login_again = await store.login("oidc", target_identity, now=_NOW)
    assert login_again.provisioned is False
    account_id = login_again.linked.account_id

    tokens = await store.get_tokens(account_id, "oidc", "sub-750")
    assert tokens is not None
    resolved = await store.resolve_provider_account(account_id, "oidc", "sub-750")
    assert resolved is not None and resolved.account_id == account_id
    listed = await store.list_for_account(account_id)
    assert len(listed) == 1 and listed[0].subject == "sub-750"

    unlinked = await store.unlink(account_id, "oidc", "sub-750", require_remaining=False, now=_NOW)
    assert unlinked.status is UnlinkStatus.UNLINKED
    assert await store.get_tokens(account_id, "oidc", "sub-750") is None
    assert await store.list_for_account(account_id) == ()


def test_oauth_account_service_refresh_lock_across_sequential_event_loops() -> None:
    """OAuthAccountService.refresh works across sequential asyncio.run() loops without cross-loop lock errors."""
    stub = _OAuthHTTPStub()

    async def issue(identity: OAuthIdentity, context: OAuthContext) -> str:
        _ = (identity, context)
        return "sess"

    client = OAuthClient(
        {"oidc": _make_provider()},
        MemoryOAuthTransactionStore(),
        issue,
        client=stub,
        clock=_NOW.timestamp,
    )
    store = MemoryOAuthAccountStore(login_method_counts={"acct-loop": 1})
    protector = AESGCMSecretProtector(SecretProtectorKey(key_version="v1", key=b"\x44" * 32))
    service = OAuthAccountService(store, protector=protector, oauth_client=client, clock=lambda: _NOW)

    async def _seed_and_refresh_first() -> ProviderTokenSet:
        await service.link(
            "acct-loop",
            "oidc",
            OAuthIdentity(issuer=_ISSUER, subject="sub-loop"),
            proof=OAuthLinkProof(account_id="acct-loop", purpose="oauth-link", security_epoch=0),
            tokens=ProviderTokenSet(access_token="acc-0", refresh_token="ref-0", scope="openid"),
        )
        return await service.refresh("acct-loop", "oidc", "sub-loop")

    async def _refresh_second() -> ProviderTokenSet:
        try:
            return await service.refresh("acct-loop", "oidc", "sub-loop")
        finally:
            await client.aclose()

    first = asyncio.run(_seed_and_refresh_first())
    second = asyncio.run(_refresh_second())
    assert first.access_token == "rotated-access-token"
    assert second.access_token == "rotated-access-token"
    assert len(stub.refresh_calls) == 2


async def test_memory_oauth_account_store_multi_issuer_link_and_unlink() -> None:
    """MemoryOAuthAccountStore retains sibling issuers sharing (account_id, provider, subject) across unlink."""
    store = MemoryOAuthAccountStore(login_method_counts={"acct-multi": 1})
    link_a = await store.link(
        "acct-multi",
        "oidc",
        OAuthIdentity(issuer="https://issuer-a.example", subject="shared-sub"),
        now=_NOW,
    )
    link_b = await store.link(
        "acct-multi",
        "oidc",
        OAuthIdentity(issuer="https://issuer-b.example", subject="shared-sub"),
        now=_NOW,
    )
    assert link_a.provider_account_id != link_b.provider_account_id
    assert {item.issuer for item in await store.list_for_account("acct-multi")} == {
        "https://issuer-a.example",
        "https://issuer-b.example",
    }

    first_unlink = await store.unlink("acct-multi", "oidc", "shared-sub", require_remaining=True, now=_NOW)
    assert first_unlink.status is UnlinkStatus.UNLINKED
    remaining = await store.list_for_account("acct-multi")
    assert [item.issuer for item in remaining] == ["https://issuer-b.example"]

    second_unlink = await store.unlink("acct-multi", "oidc", "shared-sub", require_remaining=True, now=_NOW)
    assert second_unlink.status is UnlinkStatus.UNLINKED
    assert await store.list_for_account("acct-multi") == ()
