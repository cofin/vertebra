"""App-owned OAuth authorization transactions and OpenID Connect verification."""

import base64
import hashlib
import ipaddress
import logging
import math
import re
import secrets
import time
from contextlib import contextmanager, suppress
from datetime import UTC, datetime, timedelta
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol
from urllib.parse import parse_qsl, quote_plus, urlencode, urlsplit

import anyio
import msgspec

from vertebra._vertebra import AsyncHttpClient, HttpClientError
from vertebra.framework.di import Provider
from vertebra.framework.expiring_store import ExpiringStore
from vertebra.framework.plugins import InitPlugin
from vertebra.framework.security import JWKSConfig, JWKSVerifier, Principal
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json
from vertebra.utils.sync_tools import AsyncLoopShardedResource
from vertebra.utils.validation import contains_control_or_whitespace, validate_https_url

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Generator, Mapping, Sequence
    from types import TracebackType
    from urllib.parse import SplitResult

    from vertebra.framework.config import AppConfig
    from vertebra.utils.http_client import AsyncHttpRequester

__all__ = (
    "InvalidProviderGrantError",
    "MemoryOAuthTransactionStore",
    "OAuthAuthorization",
    "OAuthCallback",
    "OAuthClient",
    "OAuthCompletion",
    "OAuthContext",
    "OAuthEndpoints",
    "OAuthError",
    "OAuthIdentity",
    "OAuthNativeRequest",
    "OAuthPlugin",
    "OAuthProvider",
    "OAuthTransaction",
    "OAuthTransactionBinding",
    "OAuthTransactionStore",
    "ProviderTokenSet",
)

_logger = logging.getLogger(__name__)


class OAuthError(ValueError):
    """Report a failed authorization without exposing callback or provider data."""

    def __init__(self, message: str = "OAuth authentication failed") -> None:
        """Initialize the public error."""
        super().__init__(message)


class InvalidProviderGrantError(OAuthError):
    """Report an OAuth invalid_grant response requiring provider reauthorization."""

    def __init__(self, message: str = "OAuth provider grant is no longer valid") -> None:
        """Initialize a secret-free invalid-grant error."""
        super().__init__(message)


class OAuthContext(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Trusted browser or native initiation binding supplied by the application."""

    binding: str
    tenant_id: str | None = None
    owner_id: str | None = None

    def __post_init__(self) -> None:
        """Require an authenticated, application-managed context identifier."""
        if not self.binding.strip():
            msg = "OAuth context requires a trusted initiation binding"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Keep the initiation binding out of diagnostics."""
        return "OAuthContext(<redacted>)"


class OAuthEndpoints(msgspec.Struct, frozen=True, gc=False):
    """Trusted HTTPS endpoints for an authorization server."""

    authorization_endpoint: str
    token_endpoint: str
    jwks_uri: str | None = None
    userinfo_endpoint: str | None = None
    response_issuer_supported: bool = False
    revocation_endpoint: str | None = None

    def __post_init__(self) -> None:
        """Require HTTPS URLs without credentials or embedded query parameters."""
        _https_uri(self.authorization_endpoint)
        _https_uri(self.token_endpoint)
        if self.jwks_uri is not None:
            _https_uri(self.jwks_uri)
        if self.userinfo_endpoint is not None:
            _https_uri(self.userinfo_endpoint)
        if self.revocation_endpoint is not None:
            _https_uri(self.revocation_endpoint)


class OAuthProvider(msgspec.Struct, frozen=True, kw_only=True):
    """An explicitly registered client and its provider and redirect policy."""

    issuer: str
    client_id: str
    redirect_uris: tuple[str, ...]
    scopes: tuple[str, ...] = ("openid",)
    endpoints: OAuthEndpoints | None = None
    profile: "_Profile" = "oidc"
    client_auth: "_ClientAuth" = "none"
    client_secret: "_Secret | None" = None
    response_mode: "_ResponseMode" = "query"
    require_response_issuer: bool = False
    native_redirect_uris: tuple[str, ...] = ()
    algorithms: tuple[str, ...] = ("RS256",)
    trusted_audiences: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Reject insecure or incomplete provider profiles at registration."""
        _https_uri(self.issuer)
        if not self.client_id.strip() or not self.redirect_uris:
            msg = "OAuth provider requires a client ID and registered redirect URIs"
            raise ValueError(msg)
        if self.profile not in ("oidc", "apple", "github", "discord") or self.response_mode not in (
            "query",
            "form_post",
        ):
            msg = "Unsupported OAuth provider profile or response mode"
            raise ValueError(msg)
        if (
            self.client_auth not in ("none", "client_secret_post", "client_secret_basic")
            or (self.client_secret is None) != (self.client_auth == "none")
            or (
                self.client_secret is not None
                and not callable(self.client_secret)
                and not _nonempty(self.client_secret)
            )
        ):
            msg = "OAuth client secret and authentication method must be configured together"
            raise ValueError(msg)
        if self.profile == "oidc" and "openid" not in self.scopes:
            msg = "OpenID Connect clients must request the openid scope"
            raise ValueError(msg)
        if self.profile in ("oidc", "apple") and (
            not self.algorithms
            or not frozenset(self.algorithms).issubset(_ASYMMETRIC_ALGORITHMS)
            or (self.endpoints is not None and self.endpoints.jwks_uri is None)
        ):
            msg = "OpenID Connect requires trusted asymmetric signing algorithms and JWKS"
            raise ValueError(msg)
        if self.profile in ("github", "discord") and (
            self.endpoints is None or self.endpoints.userinfo_endpoint is None
        ):
            msg = "OAuth profile requires a registered authenticated user endpoint"
            raise ValueError(msg)
        if self.profile == "apple" and (
            self.issuer != "https://appleid.apple.com"
            or self.endpoints != _APPLE_ENDPOINTS
            or self.response_mode != "form_post"
            or self.client_auth != "client_secret_post"
            or not self.native_redirect_uris
            or any(not self._apple_redirect(_redirect_uri(uri)) for uri in self.redirect_uris)
        ):
            msg = "Apple requires an HTTPS form_post callback, client assertion and explicit handoff redirects"
            raise ValueError(msg)
        for uri in (*self.redirect_uris, *self.native_redirect_uris):
            _redirect_uri(uri)

    def __repr__(self) -> str:
        """Identify this provider without including its client secret."""
        return f"OAuthProvider(issuer={self.issuer!r}, profile={self.profile!r})"

    @classmethod
    def google(
        cls,
        client_id: str,
        redirect_uris: tuple[str, ...],
        *,
        client_secret: "_Secret | None" = None,
        native_redirect_uris: tuple[str, ...] = (),
    ) -> "OAuthProvider":
        """Configure Google's OIDC issuer and its standard profile scopes."""
        return cls(
            issuer="https://accounts.google.com",
            client_id=client_id,
            redirect_uris=redirect_uris,
            scopes=("openid", "profile", "email"),
            client_secret=client_secret,
            client_auth="client_secret_post" if client_secret is not None else "none",
            native_redirect_uris=native_redirect_uris,
        )

    @classmethod
    def apple(
        cls,
        client_id: str,
        redirect_uris: tuple[str, ...],
        *,
        client_secret: "_Secret",
        native_redirect_uris: tuple[str, ...],
    ) -> "OAuthProvider":
        """Configure Apple's confidential form-post flow with a separate S256 handoff."""
        return cls(
            issuer="https://appleid.apple.com",
            client_id=client_id,
            redirect_uris=redirect_uris,
            profile="apple",
            scopes=("email", "name"),
            endpoints=_APPLE_ENDPOINTS,
            client_secret=client_secret,
            client_auth="client_secret_post",
            response_mode="form_post",
            native_redirect_uris=native_redirect_uris,
        )

    @classmethod
    def github(
        cls,
        client_id: str,
        redirect_uris: tuple[str, ...],
        *,
        client_secret: "_Secret",
        native_redirect_uris: tuple[str, ...] = (),
    ) -> "OAuthProvider":
        """Configure GitHub OAuth and the authenticated user API."""
        return cls(
            issuer="https://github.com",
            client_id=client_id,
            redirect_uris=redirect_uris,
            profile="github",
            scopes=("read:user",),
            client_secret=client_secret,
            client_auth="client_secret_post",
            endpoints=OAuthEndpoints(
                "https://github.com/login/oauth/authorize",
                "https://github.com/login/oauth/access_token",
                userinfo_endpoint="https://api.github.com/user",
            ),
            native_redirect_uris=native_redirect_uris,
        )

    @classmethod
    def discord(
        cls,
        client_id: str,
        redirect_uris: tuple[str, ...],
        *,
        client_secret: "_Secret | None" = None,
        native_redirect_uris: tuple[str, ...] = (),
    ) -> "OAuthProvider":
        """Configure Discord OAuth and the authenticated user API."""
        return cls(
            issuer="https://discord.com",
            client_id=client_id,
            redirect_uris=redirect_uris,
            profile="discord",
            scopes=("identify", "email"),
            client_secret=client_secret,
            client_auth="client_secret_post" if client_secret is not None else "none",
            endpoints=OAuthEndpoints(
                "https://discord.com/oauth2/authorize",
                "https://discord.com/api/oauth2/token",
                userinfo_endpoint="https://discord.com/api/users/@me",
            ),
            native_redirect_uris=native_redirect_uris,
        )

    @staticmethod
    def _apple_redirect(parsed: "SplitResult") -> bool:
        host = (parsed.hostname or "").rstrip(".")
        if parsed.scheme != "https" or "." not in host or host.endswith(".localhost"):
            return False
        try:
            ipaddress.ip_address(host)
        except ValueError:
            return True
        return False


class OAuthNativeRequest(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Registered app callback and S256 challenge generated by the native client."""

    redirect_uri: str
    code_challenge: str

    def __post_init__(self) -> None:
        """Validate the callback shape and S256 challenge length."""
        _redirect_uri(self.redirect_uri)
        if not _CHALLENGE.fullmatch(self.code_challenge):
            msg = "Native OAuth handoff requires an S256 challenge"
            raise ValueError(msg)


class OAuthAuthorization(msgspec.Struct, frozen=True, gc=False):
    """Authorization URL for the external browser and its expiration time."""

    authorization_url: str
    expires_at: float

    def __repr__(self) -> str:
        """Keep authorization state and nonce out of diagnostics."""
        return "OAuthAuthorization(<redacted>)"


class OAuthCallback(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """The callback target and parameters supplied by the authorization server."""

    redirect_uri: str
    state: str
    code: str | None = None
    issuer: str | None = None
    error: str | None = None
    response_mode: "_ResponseMode" = "query"

    @classmethod
    def parse(cls, callback_url: str, *, form: "str | bytes | Mapping[str, str] | None" = None) -> "OAuthCallback":
        """Parse the actual URL or form body. Supply raw forms to detect duplicate fields."""
        try:
            parts = _split_uri(callback_url)
            if form is not None and "?" in callback_url:
                raise OAuthError
            params: Mapping[str, str]
            if form is None or isinstance(form, str | bytes):
                raw = form.decode("ascii") if isinstance(form, bytes) else form
                pairs = parse_qsl(
                    parts.query if raw is None else raw,
                    keep_blank_values=True,
                    strict_parsing=True,
                    max_num_fields=32,
                    errors="strict",
                )
                params = dict(pairs)
                if len(params) != len(pairs):
                    raise OAuthError
            else:
                params = form
            redirect = callback_url.partition("?")[0]
            _redirect_uri(redirect)
        except ValueError:
            raise OAuthError from None
        if (
            _PRIVATE_CALLBACK_PARAMETERS.intersection(params)
            or not _nonempty(params.get("state"))
            or ("code" in params) == ("error" in params)
            or not _nonempty(params.get("code", params.get("error")))
        ):
            raise OAuthError
        return cls(
            redirect_uri=redirect,
            state=params["state"],
            issuer=params.get("iss"),
            code=params.get("code"),
            error=params.get("error"),
            response_mode="form_post" if form is not None else "query",
        )

    def __repr__(self) -> str:
        """Keep callback credentials out of diagnostics."""
        return "OAuthCallback(<redacted>)"


class ProviderTokenSet(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Validated provider OAuth tokens with redacted diagnostic representation."""

    access_token: str
    token_type: str = "Bearer"
    refresh_token: str | None = None
    expires_in: int | None = None
    expires_at: datetime | None = None
    scope: str | None = None
    id_token: str | None = None

    def __post_init__(self) -> None:
        """Validate non-empty token secrets, positive expiry duration, and UTC expiry timestamp."""
        if not self.access_token.strip():
            msg = "ProviderTokenSet.access_token must be non-empty text"
            raise ValueError(msg)
        if not self.token_type.strip():
            msg = "ProviderTokenSet.token_type must be non-empty text"
            raise ValueError(msg)
        if self.refresh_token is not None and not self.refresh_token.strip():
            msg = "ProviderTokenSet.refresh_token must be non-empty text when provided"
            raise ValueError(msg)
        if self.id_token is not None and not self.id_token.strip():
            msg = "ProviderTokenSet.id_token must be non-empty text when provided"
            raise ValueError(msg)
        if self.expires_in is not None and (isinstance(self.expires_in, bool) or self.expires_in <= 0):
            msg = "ProviderTokenSet.expires_in must be a positive integer when provided"
            raise ValueError(msg)
        if self.expires_at is not None:
            if self.expires_at.tzinfo is None or self.expires_at.utcoffset() is None:
                msg = "ProviderTokenSet.expires_at must be a timezone-aware datetime"
                raise ValueError(msg)
            utc_expires = self.expires_at.astimezone(UTC)
            if utc_expires is not self.expires_at:
                msgspec.structs.force_setattr(self, "expires_at", utc_expires)

    @property
    def scopes(self) -> frozenset[str]:
        """Immutable set of granted scopes parsed from the space- or comma-delimited scope string."""
        if self.scope is None or not self.scope.strip():
            return frozenset()
        return frozenset(part for part in _SCOPE_SPLIT.split(self.scope.strip()) if part)

    def __repr__(self) -> str:
        """Keep access, refresh, and ID token secrets out of diagnostics."""
        return (
            f"ProviderTokenSet(token_type={self.token_type!r}, "
            f"has_refresh_token={self.refresh_token is not None}, "
            f"has_id_token={self.id_token is not None}, "
            f"expires_in={self.expires_in!r}, "
            f"expires_at={self.expires_at!r}, "
            f"scope={self.scope!r})"
        )


class OAuthIdentity(msgspec.Struct, frozen=True, gc=False, kw_only=True, tag=True):
    """Verified external subject and separate optional display and contact fields."""

    issuer: str
    subject: str
    display_name: str | None = None
    email: str | None = None
    email_verified: bool = False
    picture: str | None = None
    tokens: ProviderTokenSet | None = None

    def principal(self, account_id: str, *, tenant_id: str | None = None) -> Principal:
        """Create a principal after application policy resolves the local account ID."""
        return Principal(
            subject=account_id,
            tenant_id=tenant_id,
            email=self.email if self.email_verified else None,
        )

    def __repr__(self) -> str:
        """Represent verified identity metadata without exposing raw token secrets."""
        return (
            f"OAuthIdentity(issuer={self.issuer!r}, subject={self.subject!r}, "
            f"display_name={self.display_name!r}, email={self.email!r}, "
            f"email_verified={self.email_verified!r}, picture={self.picture!r}, "
            f"has_tokens={self.tokens is not None})"
        )


class OAuthTransactionBinding(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Fields an atomic store must match before removing a transaction."""

    phase: Literal["authorization", "handoff"]
    provider: str
    redirect_uri: str
    context: OAuthContext
    challenge: str | None = None


class OAuthTransaction(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Value stored alongside the SHA-256 hash of its short-lived lookup code."""

    binding: OAuthTransactionBinding
    expires_at: float
    payload: "_AuthorizationState | OAuthIdentity"

    def __repr__(self) -> str:
        """Avoid exposing OAuth credentials or subject data in diagnostics."""
        return "OAuthTransaction(<redacted>)"


class OAuthTransactionStore(Protocol):
    """App-owned store with cross-worker atomic insert and conditional consume."""

    async def put(self, key: str, transaction: OAuthTransaction, *, now: float) -> bool:
        """Insert if absent and expire the record by its absolute timestamp."""
        ...

    async def consume(self, key: str, binding: OAuthTransactionBinding, *, now: float) -> OAuthTransaction | None:
        """Atomically return and remove an unexpired record only when its binding matches."""
        ...


class MemoryOAuthTransactionStore:
    """Process-local transaction store for tests and single-process applications."""

    __slots__ = ("_transactions",)

    def __init__(self, *, max_entries: int = 4096) -> None:
        """Create a bounded store scoped to one application."""
        self._transactions: ExpiringStore[str, OAuthTransaction] = ExpiringStore(max_entries=max_entries)

    async def put(self, key: str, transaction: OAuthTransaction, *, now: float) -> bool:
        """Insert a fresh record and reclaim expired entries."""
        return self._transactions.put(key, transaction, expires_at=transaction.expires_at, now=now)

    async def consume(self, key: str, binding: OAuthTransactionBinding, *, now: float) -> OAuthTransaction | None:
        """Match binding and remove the transaction in one step."""
        return self._transactions.take(key, now=now, match=lambda record: record.binding == binding)


class OAuthCompletion[T](msgspec.Struct, frozen=True, kw_only=True):
    """A browser session or an opaque app handoff redirect after verification."""

    session: T | None = None
    handoff_redirect: str | None = None

    def __repr__(self) -> str:
        """Keep session or handoff credentials out of diagnostics."""
        return "OAuthCompletion(<redacted>)"


class OAuthClient[T]:
    """Authorize external identities and hand verified accounts back to the application."""

    __slots__ = (
        "_ceremonies",
        "_clock",
        "_discovery",
        "_failures",
        "_handoff_ttl",
        "_http",
        "_issue_session",
        "_loops",
        "_monotonic",
        "_owns_http",
        "_providers",
        "_state_ttl",
        "_store",
    )

    def __init__(
        self,
        providers: "Mapping[str, OAuthProvider]",
        store: OAuthTransactionStore,
        issue_session: "Callable[[OAuthIdentity, OAuthContext], Awaitable[T]]",
        *,
        client: "AsyncHttpRequester | None" = None,
        state_ttl: float = 300,
        handoff_ttl: float = 60,
        clock: "Callable[[], float]" = time.time,
        monotonic: "Callable[[], float]" = time.monotonic,
    ) -> None:
        """Configure registered providers, atomic state storage and application session issuance."""
        if not all(math.isfinite(ttl) and ttl > 0 for ttl in (state_ttl, handoff_ttl)):
            msg = "OAuth transaction expiration must be finite and positive"
            raise ValueError(msg)
        self._providers = dict(providers)
        self._validate_callbacks()
        self._store = store
        self._issue_session = issue_session
        self._state_ttl = state_ttl
        self._handoff_ttl = handoff_ttl
        self._clock = clock
        self._monotonic = monotonic
        self._http = client
        self._owns_http = client is None
        self._discovery: dict[str, _DiscoveryEntry] = {}
        self._failures: dict[str, _DiscoveryFailure] = {}
        self._loops: AsyncLoopShardedResource[_LoopState] = AsyncLoopShardedResource(self._open_loop_state)
        metrics = import_optional("opentelemetry.metrics")
        self._ceremonies = (
            metrics.get_meter(__name__).create_counter("vertebra.auth.oauth.ceremonies", unit="{ceremony}")
            if metrics is not None
            else None
        )

    @property
    def providers(self) -> "Mapping[str, OAuthProvider]":
        """Read-only view of configured OAuth providers keyed by provider name."""
        return MappingProxyType(self._providers)

    @property
    def store(self) -> OAuthTransactionStore:
        """Backing atomic OAuth transaction store."""
        return self._store

    async def __aenter__(self) -> "OAuthClient[T]":
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, trace: "TracebackType | None"
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        """Drop per-loop discovery state and close the HTTP client this instance created.

        An injected client stays open. A later request creates a new owned client.
        """
        self._loops.clear()
        if self._owns_http and self._http is not None:
            client, self._http = self._http, None
            if isinstance(client, AsyncHttpClient):
                client.close()

    async def begin(
        self,
        provider: str,
        context: OAuthContext,
        *,
        redirect_uri: str,
        native: OAuthNativeRequest | None = None,
    ) -> OAuthAuthorization:
        """Create an expiring authorization request bound to this initiation and registered redirect."""
        with self._measure("authorize"):
            config = self._get_provider(provider)
            if not self._is_registered(redirect_uri, config.redirect_uris):
                raise OAuthError
            if native is None:
                if config.profile == "apple" or _redirect_uri(redirect_uri).scheme != "https":
                    raise OAuthError
            elif not self._is_registered(native.redirect_uri, config.native_redirect_uris):
                raise OAuthError
            endpoints = await self._resolve_endpoints(config)
            verifier = secrets.token_urlsafe(32) if config.profile != "apple" else None
            nonce = secrets.token_urlsafe(32) if config.profile in ("oidc", "apple") else None
            binding = OAuthTransactionBinding(
                phase="authorization",
                provider=provider,
                context=context,
                redirect_uri=redirect_uri,
            )
            payload = _AuthorizationState(
                issuer=config.issuer,
                client_id=config.client_id,
                endpoints=endpoints,
                verifier=verifier,
                nonce=nonce,
                native=native,
            )
            state, expiry = await self._save(binding, payload, self._state_ttl)
            params = {
                "response_type": "code",
                "client_id": config.client_id,
                "redirect_uri": redirect_uri,
                "scope": " ".join(config.scopes),
                "state": state,
            }
            if config.response_mode == "form_post":
                params["response_mode"] = "form_post"
            if verifier is not None:
                params.update(code_challenge=self._s256(verifier), code_challenge_method="S256")
            if nonce is not None:
                params["nonce"] = nonce
            return OAuthAuthorization(f"{endpoints.authorization_endpoint}?{urlencode(params)}", expiry)

    async def complete(self, provider: str, callback: OAuthCallback, context: OAuthContext) -> OAuthCompletion[T]:
        """Consume the bound callback, verify the provider identity and issue a session or handoff."""
        with self._measure("callback"):
            config = self._get_provider(provider)
            if (
                not self._is_registered(callback.redirect_uri, config.redirect_uris)
                or callback.response_mode != config.response_mode
                or (callback.issuer is not None and callback.issuer != config.issuer)
                or (config.require_response_issuer and callback.issuer is None)
            ):
                raise OAuthError
            binding = OAuthTransactionBinding(
                phase="authorization",
                provider=provider,
                context=context,
                redirect_uri=callback.redirect_uri,
            )
            transaction = await self._take(callback.state, binding)
            if (
                not isinstance(transaction, _AuthorizationState)
                or transaction.issuer != config.issuer
                or transaction.client_id != config.client_id
                or (transaction.endpoints.response_issuer_supported and callback.issuer is None)
                or callback.error is not None
                or not _nonempty(callback.code)
                or (transaction.verifier is None) != (config.profile == "apple")
            ):
                raise OAuthError
            identity = await self._authenticate(config, transaction, callback)
            if transaction.native is None:
                return OAuthCompletion(session=await self._issue_session(identity, context))
            native = transaction.native
            if not self._is_registered(native.redirect_uri, config.native_redirect_uris):
                raise OAuthError
            binding = OAuthTransactionBinding(
                phase="handoff",
                provider=provider,
                context=context,
                redirect_uri=native.redirect_uri,
                challenge=native.code_challenge,
            )
            code, _ = await self._save(binding, identity, self._handoff_ttl)
            return OAuthCompletion(handoff_redirect=f"{native.redirect_uri}?{urlencode({'code': code})}")

    async def exchange_handoff(
        self,
        provider: str,
        code: str,
        verifier: str,
        context: OAuthContext,
        *,
        redirect_uri: str,
    ) -> T:
        """Issue the app session only after the one-use handoff and its S256 proof match."""
        with self._measure("handoff"):
            config = self._get_provider(provider)
            if not self._is_registered(redirect_uri, config.native_redirect_uris) or not _PROOF.fullmatch(verifier):
                raise OAuthError
            binding = OAuthTransactionBinding(
                phase="handoff",
                provider=provider,
                context=context,
                redirect_uri=redirect_uri,
                challenge=self._s256(verifier),
            )
            identity = await self._take(code, binding)
            if not isinstance(identity, OAuthIdentity) or identity.issuer != config.issuer:
                raise OAuthError
            return await self._issue_session(identity, context)

    async def refresh_token(
        self,
        provider: str,
        refresh_token: str,
        *,
        scopes: "Sequence[str] | str | None" = None,
    ) -> ProviderTokenSet:
        """Exchange a stored refresh token for a rotated provider token set.

        Args:
            provider: Registered provider name.
            refresh_token: Previously issued provider refresh token.
            scopes: Optional scope string or sequence of scope names to request.

        Returns:
            Validated rotated ``ProviderTokenSet``.

        Raises:
            InvalidProviderGrantError: When the provider rejects the refresh token with ``invalid_grant``.
            OAuthError: When the provider is unknown, input is invalid, or the token request fails.
        """
        with self._measure("refresh"):
            if not _nonempty(refresh_token):
                raise OAuthError
            config = self._get_provider(provider)
            endpoints = await self._resolve_endpoints(config)
            form: dict[str, str] = {
                "grant_type": "refresh_token",
                "refresh_token": refresh_token,
                "client_id": config.client_id,
            }
            default_scope: str | None = None
            if scopes is not None:
                scope_str = (
                    " ".join(scopes.split())
                    if isinstance(scopes, str)
                    else " ".join(part.strip() for part in scopes if _nonempty(part))
                )
                if not scope_str:
                    raise OAuthError
                form["scope"] = scope_str
                default_scope = scope_str
            auth = self._apply_client_auth(config, form)
            payload = await self._request_token_payload(endpoints.token_endpoint, form, auth=auth)
            token_set = self._parse_token_set(
                payload,
                default_scope=default_scope,
                fallback_refresh_token=refresh_token,
                allow_missing_access_token=False,
            )
            if token_set is None:
                raise OAuthError
            return token_set

    async def revoke_token(
        self,
        provider: str,
        token: str,
        *,
        token_type_hint: str | None = None,
    ) -> bool:
        """Revoke an access or refresh token via RFC 7009 when a revocation endpoint is configured.

        Args:
            provider: Registered provider name.
            token: Access or refresh token to revoke upstream.
            token_type_hint: Optional RFC 7009 hint (``"access_token"`` or ``"refresh_token"``).

        Returns:
            ``True`` when the provider accepted revocation, or ``False`` when no revocation endpoint is configured.

        Raises:
            OAuthError: When the provider or hint is invalid or the upstream revocation request fails.
        """
        with self._measure("revoke"):
            if not _nonempty(token):
                raise OAuthError
            if token_type_hint is not None and token_type_hint not in _TOKEN_TYPE_HINTS:
                raise OAuthError
            config = self._get_provider(provider)
            endpoints = await self._resolve_endpoints(config)
            if endpoints.revocation_endpoint is None:
                return False
            form: dict[str, str] = {
                "token": token,
                "client_id": config.client_id,
            }
            if token_type_hint is not None:
                form["token_type_hint"] = token_type_hint
            auth = self._apply_client_auth(config, form)
            request_headers = self._form_headers(auth=auth)
            body = urlencode(form).encode()
            try:
                response = await self._client().request(
                    "POST",
                    endpoints.revocation_endpoint,
                    headers=request_headers,
                    body=body,
                )
            except HttpClientError:
                raise OAuthError from None
            if response.status not in (200, 204):
                raise OAuthError
            return True

    def _validate_callbacks(self) -> None:
        claims: dict[tuple[str, str | None, int | None, str], str] = {}
        for name, config in self._providers.items():
            if not name.strip():
                msg = "OAuth provider names must be nonempty"
                raise ValueError(msg)
            for uri in config.redirect_uris:
                parts = _redirect_uri(uri)
                port = (parts.port or 443) if parts.scheme == "https" else None
                callback = (parts.scheme, parts.hostname, port, parts.path or "/")
                previous = claims.setdefault(callback, name)
                if previous != name:
                    msg = "OAuth providers must use distinct registered callback URLs"
                    raise ValueError(msg)

    def _get_provider(self, name: str) -> OAuthProvider:
        provider = self._providers.get(name)
        if provider is None:
            raise OAuthError
        return provider

    @contextmanager
    def _measure(self, ceremony: Literal["authorize", "callback", "handoff", "refresh", "revoke"]) -> "Generator[None]":
        outcome = "error"
        try:
            yield
        except OAuthError:
            outcome = "rejected"
            raise
        else:
            outcome = "success"
        finally:
            if self._ceremonies is not None:
                with suppress(Exception):
                    self._ceremonies.add(1, {"ceremony": ceremony, "outcome": outcome})

    def _client(self) -> "AsyncHttpRequester":
        if self._http is None:
            self._http = AsyncHttpClient(timeout_s=10.0, follow_redirects=False, trust_env=False)
        return self._http

    async def _open_loop_state(self) -> "_LoopState":
        return _LoopState()

    async def _resolve_endpoints(self, config: OAuthProvider) -> OAuthEndpoints:
        if config.endpoints is not None:
            return config.endpoints
        issuer = config.issuer
        now = self._monotonic()
        entry = self._discovery.get(issuer)
        if entry is not None and entry.fresh_until > now:
            return entry.endpoints
        stale = entry.endpoints if entry is not None and entry.stale_until > now else None
        state = await self._loops.get()
        flight = state.flights.get(issuer)
        if flight is not None:
            if stale is not None:
                return stale
            await flight.wait()
            entry = self._discovery.get(issuer)
            if entry is not None and entry.fresh_until > self._monotonic():
                return entry.endpoints
            raise OAuthError
        failure = self._failures.get(issuer)
        if failure is not None and failure.retry_at > now:
            if stale is not None:
                return stale
            raise OAuthError
        flight = state.flights[issuer] = anyio.Event()
        try:
            endpoints = await self._discover_endpoints(config)
        except OAuthError:
            shortest, longest = _DISCOVERY_BACKOFF_SECONDS
            delay = shortest if failure is None else min(failure.delay * 2, longest)
            self._failures[issuer] = _DiscoveryFailure(self._monotonic() + delay, delay)
            if stale is not None:
                return stale
            raise
        else:
            fresh_until = self._monotonic() + _DISCOVERY_FRESH_SECONDS
            self._discovery[issuer] = _DiscoveryEntry(endpoints, fresh_until, fresh_until + _DISCOVERY_STALE_SECONDS)
            self._failures.pop(issuer, None)
            return endpoints
        finally:
            del state.flights[issuer]
            flight.set()

    async def _discover_endpoints(self, config: OAuthProvider) -> OAuthEndpoints:
        doc = await self._request_json("GET", f"{config.issuer.rstrip('/')}/.well-known/openid-configuration")
        methods = doc.get("code_challenge_methods_supported")
        if doc.get("issuer") != config.issuer or not isinstance(methods, list) or "S256" not in methods:
            raise OAuthError
        raw_revocation = doc.get("revocation_endpoint")
        revocation_endpoint: str | None = None
        if raw_revocation is not None:
            if not isinstance(raw_revocation, str) or not raw_revocation.strip():
                raise OAuthError
            revocation_endpoint = raw_revocation
        try:
            return OAuthEndpoints(
                _required_text(doc, "authorization_endpoint"),
                _required_text(doc, "token_endpoint"),
                jwks_uri=_required_text(doc, "jwks_uri"),
                response_issuer_supported=doc.get("authorization_response_iss_parameter_supported") is True,
                revocation_endpoint=revocation_endpoint,
            )
        except ValueError:
            raise OAuthError from None

    async def _save(
        self,
        binding: OAuthTransactionBinding,
        payload: "_AuthorizationState | OAuthIdentity",
        ttl: float,
    ) -> tuple[str, float]:
        lookup = secrets.token_urlsafe(32)
        now = self._clock()
        record = OAuthTransaction(binding=binding, expires_at=now + ttl, payload=payload)
        if not await self._store.put(self._lookup_key(lookup), record, now=now):
            raise OAuthError
        return lookup, record.expires_at

    async def _take(self, lookup: str, binding: OAuthTransactionBinding) -> "_AuthorizationState | OAuthIdentity":
        if not _CHALLENGE.fullmatch(lookup):
            raise OAuthError
        now = self._clock()
        record = await self._store.consume(self._lookup_key(lookup), binding, now=now)
        if record is None or record.expires_at <= now or record.binding != binding:
            raise OAuthError
        return record.payload

    async def _authenticate(
        self,
        config: OAuthProvider,
        state: "_AuthorizationState",
        callback: OAuthCallback,
    ) -> OAuthIdentity:
        form = {
            "grant_type": "authorization_code",
            "code": callback.code or "",
            "client_id": config.client_id,
            "redirect_uri": callback.redirect_uri,
        }
        if state.verifier is not None:
            form["code_verifier"] = state.verifier
        auth = self._apply_client_auth(config, form)
        tokens = await self._request_json("POST", state.endpoints.token_endpoint, data=form, auth=auth)
        default_scope = " ".join(config.scopes)
        if config.profile in ("oidc", "apple"):
            identity = await self._verify_identity(config, state, _required_text(tokens, "id_token"))
            token_set = self._parse_token_set(
                tokens,
                default_scope=default_scope,
                allow_missing_access_token=True,
            )
            return msgspec.structs.replace(identity, tokens=token_set) if token_set is not None else identity
        access_token = _required_text(tokens, "access_token")
        if _optional_text(tokens.get("token_type")).lower() != "bearer" or not _BEARER_TOKEN.fullmatch(access_token):
            raise OAuthError
        userinfo = state.endpoints.userinfo_endpoint
        if userinfo is None:
            raise OAuthError
        claims = await self._request_json("GET", userinfo, headers={"Authorization": f"Bearer {access_token}"})
        token_set = self._parse_token_set(
            tokens,
            default_scope=default_scope,
            allow_missing_access_token=False,
        )
        return msgspec.structs.replace(self._profile_identity(config, claims), tokens=token_set)

    def _apply_client_auth(self, config: OAuthProvider, form: dict[str, str]) -> tuple[str, str] | None:
        if config.client_secret is None:
            return None
        try:
            secret = config.client_secret() if callable(config.client_secret) else config.client_secret
        except Exception:
            _logger.debug("OAuth client_secret provider failed", exc_info=True)
            raise OAuthError from None
        if not _nonempty(secret):
            raise OAuthError
        if config.client_auth == "client_secret_basic":
            del form["client_id"]
            return (quote_plus(config.client_id), quote_plus(secret))
        form["client_secret"] = secret
        return None

    async def _request_token_payload(
        self,
        url: str,
        data: "Mapping[str, str]",
        *,
        auth: tuple[str, str] | None = None,
    ) -> dict[str, Any]:
        request_headers = self._form_headers(auth=auth)
        body = urlencode(data).encode()
        try:
            response = await self._client().request("POST", url, headers=request_headers, body=body)
        except HttpClientError:
            raise OAuthError from None
        parsed: Any = None
        if response.content:
            try:
                parsed = decode_json(response.content)
            except (msgspec.DecodeError, UnicodeError):
                parsed = None
        if response.status == 400 and isinstance(parsed, dict) and parsed.get("error") == "invalid_grant":
            raise InvalidProviderGrantError
        if response.status != 200 or not isinstance(parsed, dict):
            raise OAuthError
        if "error" in parsed:
            if parsed.get("error") == "invalid_grant":
                raise InvalidProviderGrantError
            raise OAuthError
        return parsed

    def _parse_token_set(
        self,
        payload: "Mapping[str, Any]",
        *,
        default_scope: str | None = None,
        fallback_refresh_token: str | None = None,
        allow_missing_access_token: bool = False,
    ) -> ProviderTokenSet | None:
        raw_access = payload.get("access_token")
        if raw_access is None:
            if allow_missing_access_token:
                return None
            raise OAuthError
        if not isinstance(raw_access, str) or not raw_access.strip():
            raise OAuthError
        raw_type = _optional_text(payload.get("token_type"), "Bearer")
        token_type = "Bearer" if raw_type.lower() == "bearer" else raw_type
        raw_refresh = payload.get("refresh_token")
        if raw_refresh is not None and (not isinstance(raw_refresh, str) or not raw_refresh.strip()):
            raise OAuthError
        refresh_token = raw_refresh if raw_refresh is not None else fallback_refresh_token
        raw_id = payload.get("id_token")
        if raw_id is not None and (not isinstance(raw_id, str) or not raw_id.strip()):
            raise OAuthError
        scope = _optional_text(payload.get("scope")) or default_scope or None
        expires_in: int | None = None
        expires_at: datetime | None = None
        raw_expires = payload.get("expires_in")
        if raw_expires is not None:
            expires_in = self._parse_expires_in(raw_expires)
            expires_at = datetime.fromtimestamp(self._clock(), tz=UTC) + timedelta(seconds=expires_in)
        try:
            return ProviderTokenSet(
                access_token=raw_access,
                token_type=token_type,
                refresh_token=refresh_token,
                expires_in=expires_in,
                expires_at=expires_at,
                scope=scope,
                id_token=raw_id,
            )
        except ValueError:
            raise OAuthError from None

    async def _verify_identity(
        self,
        config: OAuthProvider,
        state: "_AuthorizationState",
        token: str,
    ) -> OAuthIdentity:
        jwks = state.endpoints.jwks_uri
        if jwks is None or state.nonce is None:
            raise OAuthError
        key = (config.issuer, config.client_id, jwks, config.algorithms)
        loop_state = await self._loops.get()
        verifier = loop_state.verifiers.get(key)
        if verifier is None:
            verifier = JWKSVerifier(
                JWKSConfig(jwks, issuer=config.issuer, audience=config.client_id, algorithms=config.algorithms),
                async_client=self._client(),
            )
            loop_state.verifiers[key] = verifier
        try:
            claims = (await verifier.verify_token(token)).claims
        except (RuntimeError, ValueError, HttpClientError):
            raise OAuthError from None
        nonce, audiences, azp = claims.get("nonce"), claims.get("aud"), claims.get("azp")
        if isinstance(audiences, str):
            audiences = [audiences]
        if (
            not isinstance(nonce, str)
            or not nonce.isascii()
            or not secrets.compare_digest(state.nonce, nonce)
            or not self._numeric_date(claims.get("iat"))
            or not self._numeric_date(claims.get("exp"))
            or not isinstance(audiences, list)
            or any(not isinstance(audience, str) for audience in audiences)
            or config.client_id not in audiences
            or not set(audiences).issubset({config.client_id, *config.trusted_audiences})
            or ((len(audiences) > 1 or "azp" in claims) and azp != config.client_id)
        ):
            raise OAuthError
        return self._profile_identity(config, claims)

    async def _request_json(
        self,
        method: str,
        url: str,
        *,
        data: "Mapping[str, str] | None" = None,
        auth: tuple[str, str] | None = None,
        headers: "Mapping[str, str] | None" = None,
    ) -> dict[str, Any]:
        request_headers = {"Accept": "application/json", **(headers or {})}
        body: bytes | None = None
        if data is not None:
            body = urlencode(data).encode()
            request_headers["Content-Type"] = "application/x-www-form-urlencoded"
        if auth is not None:
            credentials = base64.b64encode(f"{auth[0]}:{auth[1]}".encode()).decode("ascii")
            request_headers["Authorization"] = f"Basic {credentials}"
        try:
            response = await self._client().request(method, url, headers=request_headers, body=body)
            response.raise_for_status()
            parsed = decode_json(response.content)
        except (HttpClientError, msgspec.DecodeError, UnicodeError):
            raise OAuthError from None
        if not isinstance(parsed, dict) or "error" in parsed:
            raise OAuthError
        return parsed

    @staticmethod
    def _form_headers(*, auth: tuple[str, str] | None = None) -> dict[str, str]:
        headers = {
            "Accept": "application/json",
            "Content-Type": "application/x-www-form-urlencoded",
        }
        if auth is not None:
            credentials = base64.b64encode(f"{auth[0]}:{auth[1]}".encode()).decode("ascii")
            headers["Authorization"] = f"Basic {credentials}"
        return headers

    @staticmethod
    def _parse_expires_in(value: Any) -> int:
        if isinstance(value, str) and value.isascii() and value.isdigit():
            value = int(value)
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0 or value > _MAX_EXPIRES_IN_SECONDS:
            raise OAuthError
        return value

    @staticmethod
    def _is_registered(uri: str, registered: tuple[str, ...]) -> bool:
        try:
            parsed = _redirect_uri(uri)
        except ValueError:
            return False
        if uri in registered:
            return True
        if parsed.scheme != "http" or parsed.port is None:
            return False
        expected = parsed._replace(netloc=f"[{parsed.hostname}]" if parsed.hostname == "::1" else "127.0.0.1")
        return expected.geturl() in registered

    @staticmethod
    def _lookup_key(value: str) -> str:
        return hashlib.sha256(value.encode("ascii")).hexdigest()

    @staticmethod
    def _s256(verifier: str) -> str:
        return base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest()).decode("ascii").rstrip("=")

    @staticmethod
    def _numeric_date(value: Any) -> bool:
        return type(value) is int or (isinstance(value, float) and math.isfinite(value))

    @staticmethod
    def _profile_identity(config: OAuthProvider, claims: "Mapping[str, Any]") -> OAuthIdentity:
        if config.profile == "github":
            user_id = claims.get("id")
            if type(user_id) is not int or user_id <= 0:
                raise OAuthError
            subject = str(user_id)
            display = _optional_text(claims.get("name")) or _optional_text(claims.get("login"))
        elif config.profile == "discord":
            subject = _required_text(claims, "id")
            if not subject.isascii() or not subject.isdecimal():
                raise OAuthError
            display = _optional_text(claims.get("global_name")) or _optional_text(claims.get("username"))
        else:
            subject = _required_text(claims, "sub")
            display = _optional_text(claims.get("name"))
        email = _optional_text(claims.get("email"))
        verified = claims.get("verified" if config.profile == "discord" else "email_verified")
        email_verified = bool(email) and (
            (verified is True and config.profile != "github") or (config.profile == "apple" and verified == "true")
        )
        return OAuthIdentity(
            issuer=config.issuer,
            subject=subject,
            display_name=display or None,
            email=email or None,
            email_verified=email_verified,
            picture=_optional_text(claims.get("picture") or claims.get("avatar_url")) or None,
        )


class OAuthPlugin(InitPlugin):
    """Init plugin registering OAuthClient in application state, DI, and shutdown hooks."""

    __slots__ = ("_client", "_dependency_key", "_state_key")

    def __init__(
        self,
        client_or_providers: "OAuthClient[Any] | Mapping[str, OAuthProvider]",
        *,
        issue_session: "Callable[[OAuthIdentity, OAuthContext], Awaitable[Any]] | None" = None,
        store: OAuthTransactionStore | None = None,
        http_client: "AsyncHttpRequester | None" = None,
        state_ttl: float = 300,
        handoff_ttl: float = 60,
        clock: "Callable[[], float]" = time.time,
        monotonic: "Callable[[], float]" = time.monotonic,
        dependency_key: str = "oauth",
        state_key: str = "oauth",
    ) -> None:
        """Initialize the OAuth plugin from an OAuthClient or provider mapping and session issuer."""
        if isinstance(client_or_providers, OAuthClient):
            if issue_session is not None or store is not None or http_client is not None:
                msg = "OAuthPlugin accepts either an OAuthClient instance or provider configuration, not both"
                raise ValueError(msg)
            self._client: OAuthClient[Any] = client_or_providers
        else:
            if issue_session is None:
                msg = "OAuthPlugin requires issue_session when configured with a provider mapping"
                raise ValueError(msg)
            resolved_store = store if store is not None else MemoryOAuthTransactionStore()
            self._client = OAuthClient(
                client_or_providers,
                resolved_store,
                issue_session,
                client=http_client,
                state_ttl=state_ttl,
                handoff_ttl=handoff_ttl,
                clock=clock,
                monotonic=monotonic,
            )
        self._dependency_key = dependency_key
        self._state_key = state_key

    @property
    def client(self) -> OAuthClient[Any]:
        """Managed OAuthClient instance."""
        return self._client

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Register OAuthClient in application state, DI, and graceful shutdown hooks."""
        app_config.state[self._state_key] = self._client
        app_config.dependencies.setdefault(
            OAuthClient,
            Provider.value(self._client, key=OAuthClient, scope="app"),
        )
        app_config.dependencies.setdefault(
            self._dependency_key,
            Provider.value(self._client, key=self._dependency_key, scope="app"),
        )
        app_config.on_shutdown.append(self._client.aclose)
        return app_config


type _Profile = Literal["oidc", "apple", "github", "discord"]
type _ResponseMode = Literal["query", "form_post"]
type _ClientAuth = Literal["none", "client_secret_post", "client_secret_basic"]
type _Secret = str | Callable[[], str]

_PROOF = re.compile(r"[A-Za-z0-9._~-]{43,128}")
_CHALLENGE = re.compile(r"[A-Za-z0-9_-]{43}")
_BEARER_TOKEN = re.compile(r"[A-Za-z0-9._~+/-]+=*")
_SCOPE_SPLIT = re.compile(r"[\s,]+")
_PRIVATE_SCHEME = re.compile(r"[a-z][a-z0-9+-]*(?:\.[a-z][a-z0-9+-]*)+")
_PRIVATE_CALLBACK_PARAMETERS = frozenset({"access_token", "id_token", "refresh_token", "client_secret"})
_TOKEN_TYPE_HINTS = frozenset({"access_token", "refresh_token"})
_ASYMMETRIC_ALGORITHMS = frozenset(
    {"RS256", "RS384", "RS512", "PS256", "PS384", "PS512", "ES256", "ES384", "ES512", "EdDSA"}
)
_DISCOVERY_FRESH_SECONDS: Final = 300.0
_DISCOVERY_STALE_SECONDS: Final = 3600.0
_DISCOVERY_BACKOFF_SECONDS: Final = (1.0, 60.0)
_MAX_EXPIRES_IN_SECONDS: Final = 315_360_000


class _AuthorizationState(msgspec.Struct, frozen=True, gc=False, kw_only=True, tag=True):
    issuer: str
    client_id: str
    endpoints: OAuthEndpoints
    verifier: str | None
    nonce: str | None
    native: OAuthNativeRequest | None

    def __repr__(self) -> str:
        return "_AuthorizationState(<redacted>)"


class _DiscoveryEntry(msgspec.Struct, frozen=True, gc=False):
    endpoints: OAuthEndpoints
    fresh_until: float
    stale_until: float


class _DiscoveryFailure(msgspec.Struct, frozen=True, gc=False):
    retry_at: float
    delay: float


class _LoopState:
    __slots__ = ("flights", "verifiers")

    def __init__(self) -> None:
        self.flights: dict[str, anyio.Event] = {}
        self.verifiers: dict[tuple[str, str, str, tuple[str, ...]], JWKSVerifier] = {}


def _split_uri(uri: str) -> "SplitResult":
    if (
        not uri.isascii()
        or not uri.isprintable()
        or contains_control_or_whitespace(uri)
        or any(character in uri for character in ("\\", "#"))
    ):
        msg = "OAuth URLs must be ASCII absolute URIs without fragments"
        raise ValueError(msg)
    parsed = urlsplit(uri)
    if parsed.username is not None or parsed.password is not None or parsed.port == 0:
        msg = "OAuth URLs must not include user information or an invalid port"
        raise ValueError(msg)
    return parsed


def _https_uri(uri: str) -> "SplitResult":
    try:
        validate_https_url(uri, label="OAuth URL")
    except ValueError as exc:
        msg = "OAuth issuer and endpoint URLs must use HTTPS without query parameters"
        raise ValueError(msg) from exc
    return urlsplit(uri)


def _redirect_uri(uri: str) -> "SplitResult":
    parsed = _split_uri(uri)
    if "?" not in uri:
        if parsed.scheme == "https":
            return _https_uri(uri)
        if (
            parsed.scheme == "http"
            and uri.startswith("http://")
            and parsed.hostname in {"127.0.0.1", "::1"}
            and parsed.path.startswith("/")
        ):
            return parsed
        if (
            _PRIVATE_SCHEME.fullmatch(parsed.scheme)
            and not parsed.netloc
            and uri.startswith(f"{parsed.scheme}:/")
            and not uri.startswith(f"{parsed.scheme}://")
        ):
            return parsed
    msg = "OAuth redirects require HTTPS, loopback HTTP or a reverse-domain app scheme"
    raise ValueError(msg)


def _nonempty(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _optional_text(value: Any, default: str = "") -> str:
    return value if _nonempty(value) else default


def _required_text(record: "Mapping[str, Any]", field: str) -> str:
    value = record.get(field)
    if isinstance(value, str) and value.strip():
        return value
    raise OAuthError


_APPLE_ENDPOINTS = OAuthEndpoints(
    "https://appleid.apple.com/auth/authorize",
    "https://appleid.apple.com/auth/token",
    jwks_uri="https://appleid.apple.com/auth/keys",
)
