"""Remote token introspection and client-side PKCE token acquisition."""

import hmac
import logging
import math
import secrets
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING
from urllib.parse import urlencode, urlsplit

import msgspec

from vertebra.agent.mcp.auth import MCPAuthError
from vertebra.agent.mcp.oauth_proxy.models import (
    _BEARER_TOKEN_RE,
    _DCR_AUTH_METHODS,
    PKCE_METHOD_S256,
    OAuthTokenSet,
    PKCEAuthorizationRequest,
    _append_query_params,
    _assert_safe_remote_url,
    _AuthorizeHandler,
    _build_requester,
    _ClientAuthMethod,
    _DnsResolver,
    _format_basic_auth,
    _get_loop_lock,
    _matches_audiences,
    _normalize_scopes,
    _parse_expires_at,
    _parse_scope_field,
    _parse_single_value_params,
    _resolve_secret,
    _SecretValue,
    _sha256_digest,
    _UpstreamAuthMethod,
    _validate_client_redirect_uri,
    _validate_endpoint_url,
    derive_pkce_challenge,
    generate_pkce_verifier,
)
from vertebra.framework.security import AuthenticatedPrincipal
from vertebra.utils.serializers import decode_json
from vertebra.utils.validation import contains_control_or_whitespace, validate_strict_audiences

if TYPE_CHECKING:
    import asyncio

    from vertebra.utils.http_client import AsyncHttpRequester

__all__ = ("IntrospectionTokenVerifier", "OAuthPKCETokenProvider")

_logger = logging.getLogger(__name__)


class IntrospectionTokenVerifier:
    """RFC 7662 opaque token verifier with bounded SHA-256 TTL caching.

    Active introspection results are cached under the SHA-256 digest of the raw token
    for ``min(ttl_seconds, exp - now)`` seconds; raw tokens and client secrets are
    never retained in cache keys, logs, or ``__repr__``.
    """

    __slots__ = (
        "_allow_insecure_localhost",
        "_audiences",
        "_auth_method",
        "_cache",
        "_client",
        "_client_id",
        "_client_secret",
        "_clock",
        "_dns_resolver",
        "_endpoint",
        "_issuer",
        "_lock",
        "_max_cache_entries",
        "_native_public_client",
        "_required_scopes",
        "_token_type_hint",
        "_ttl_seconds",
        "_uses_native_client",
    )

    def __init__(
        self,
        *,
        introspection_endpoint: str,
        client_id: str,
        client_secret: _SecretValue,
        issuer: str | None = None,
        audience: str | Sequence[str] | None = None,
        required_scopes: Sequence[str] = (),
        auth_method: _UpstreamAuthMethod = "client_secret_basic",
        token_type_hint: str | None = "access_token",
        ttl_seconds: float = 60.0,
        max_cache_entries: int = 1024,
        allow_insecure_localhost: bool = False,
        client: "AsyncHttpRequester | None" = None,
        dns_resolver: _DnsResolver | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        _validate_endpoint_url(
            introspection_endpoint,
            allow_insecure_localhost=allow_insecure_localhost,
            label="IntrospectionTokenVerifier.introspection_endpoint",
        )
        if not client_id.strip() or contains_control_or_whitespace(client_id):
            raise MCPAuthError("IntrospectionTokenVerifier.client_id must be a non-empty token")
        if isinstance(client_secret, str) and not client_secret:
            raise MCPAuthError("IntrospectionTokenVerifier.client_secret must be non-empty")
        if not isinstance(client_secret, str) and not callable(client_secret):
            raise MCPAuthError("IntrospectionTokenVerifier.client_secret must be a string or callable")
        if auth_method not in {"client_secret_basic", "client_secret_post"}:
            raise MCPAuthError("Unsupported introspection client authentication method")
        if not math.isfinite(ttl_seconds) or not 0 <= ttl_seconds <= 300:
            raise MCPAuthError("IntrospectionTokenVerifier.ttl_seconds must be between 0 and 300 seconds")
        if max_cache_entries < 1:
            raise MCPAuthError("IntrospectionTokenVerifier.max_cache_entries must be positive")
        if issuer is not None and (not issuer.strip() or contains_control_or_whitespace(issuer)):
            raise MCPAuthError("IntrospectionTokenVerifier.issuer must be a valid non-empty string")

        self._endpoint = introspection_endpoint
        self._client_id = client_id
        self._client_secret = client_secret
        self._issuer = issuer
        self._audiences: tuple[str, ...] | None = (
            validate_strict_audiences(audience, label="IntrospectionTokenVerifier.audience")
            if audience is not None
            else None
        )
        self._required_scopes = _normalize_scopes(tuple(required_scopes))
        self._auth_method: _UpstreamAuthMethod = auth_method
        self._token_type_hint = token_type_hint
        self._ttl_seconds = float(ttl_seconds)
        self._max_cache_entries = max_cache_entries
        self._allow_insecure_localhost = allow_insecure_localhost
        self._client, self._uses_native_client = _build_requester(
            client,
            allow_insecure_localhost=allow_insecure_localhost,
        )
        self._native_public_client = client is None and self._uses_native_client and not allow_insecure_localhost
        self._dns_resolver = dns_resolver
        self._clock = clock
        self._lock = threading.Lock()
        self._cache: dict[bytes, tuple[float, AuthenticatedPrincipal]] = {}

    @property
    def introspection_endpoint(self) -> str:
        """Return the configured RFC 7662 introspection endpoint URL."""
        return self._endpoint

    @property
    def ttl_seconds(self) -> float:
        """Return the upper bound cache lifetime in seconds."""
        return self._ttl_seconds

    def __repr__(self) -> str:
        """Render verifier summary without exposing client credentials or cached tokens."""
        return (
            f"IntrospectionTokenVerifier(introspection_endpoint={self._endpoint!r}, "
            f"client_id={self._client_id!r}, ttl_seconds={self._ttl_seconds!r})"
        )

    async def __call__(self, token: str) -> AuthenticatedPrincipal:
        """Verify ``token`` via RFC 7662 introspection for ``MCPAuthPolicy`` compatibility."""
        return await self.verify_token(token)

    async def verify_token(self, token: str) -> AuthenticatedPrincipal:
        """Introspect an opaque access token and return a validated ``AuthenticatedPrincipal``.

        Raises:
            MCPAuthError: When the token is inactive, expired, lacks audience/scopes, or fails introspection.
        """
        if not token or contains_control_or_whitespace(token):
            raise MCPAuthError("Invalid bearer token for introspection")

        digest = _sha256_digest(token)
        now = self._clock()
        if self._ttl_seconds > 0:
            with self._lock:
                cached = self._cache.get(digest)
                if cached is not None and cached[0] > now:
                    return cached[1]
                self._cache.pop(digest, None)

        await _assert_safe_remote_url(
            self._endpoint,
            allow_insecure_localhost=self._allow_insecure_localhost,
            dns_resolver=self._dns_resolver,
            enforce_os_dns=self._uses_native_client,
            native_public_client=self._native_public_client,
            label="introspection_endpoint",
        )
        secret = await _resolve_secret(self._client_secret)
        headers: dict[str, str] = {
            "Accept": "application/json",
            "Content-Type": "application/x-www-form-urlencoded",
        }
        form: dict[str, str] = {"token": token}
        if self._token_type_hint:
            form["token_type_hint"] = self._token_type_hint
        if self._auth_method == "client_secret_basic":
            headers["Authorization"] = _format_basic_auth(self._client_id, secret)
        else:
            form["client_id"] = self._client_id
            form["client_secret"] = secret

        try:
            response = await self._client.request(
                "POST", self._endpoint, headers=headers, body=urlencode(form).encode()
            )
        except Exception:
            _logger.debug("RFC 7662 introspection request failed", exc_info=True)
            raise MCPAuthError("Token introspection request failed") from None
        if response.status != 200:
            raise MCPAuthError("Token introspection endpoint returned an invalid status")
        try:
            document = decode_json(response.content)
        except msgspec.DecodeError:
            raise MCPAuthError("Token introspection response is not valid JSON") from None
        if not isinstance(document, Mapping):
            raise MCPAuthError("Token introspection response must be a JSON object")

        if document.get("active") is not True:
            raise MCPAuthError("Introspected token is inactive")

        now = self._clock()
        exp_val = document.get("exp")
        exp: float | None = None
        if exp_val is not None:
            if isinstance(exp_val, bool) or not isinstance(exp_val, (int, float)) or not math.isfinite(exp_val):
                raise MCPAuthError("Introspected token has invalid exp claim")
            exp = float(exp_val)
            if exp <= now:
                raise MCPAuthError("Introspected token is expired")

        nbf_val = document.get("nbf")
        if nbf_val is not None:
            if isinstance(nbf_val, bool) or not isinstance(nbf_val, (int, float)) or not math.isfinite(nbf_val):
                raise MCPAuthError("Introspected token has invalid nbf claim")
            if float(nbf_val) > now:
                raise MCPAuthError("Introspected token is not yet valid")

        if self._issuer is not None and document.get("iss") != self._issuer:
            raise MCPAuthError("Introspected token issuer does not match")

        if self._audiences is not None:
            aud_match = _matches_audiences(document.get("aud"), self._audiences)
            res_match = _matches_audiences(document.get("resource"), self._audiences)
            if not aud_match and not res_match:
                raise MCPAuthError("Introspected token audience does not match")

        scopes = _parse_scope_field(document.get("scope"))
        if self._required_scopes and not set(self._required_scopes).issubset(scopes):
            raise MCPAuthError("Introspected token lacks required scopes")

        raw_sub = document.get("sub") or document.get("username") or document.get("client_id")
        if not isinstance(raw_sub, str) or not raw_sub.strip():
            raise MCPAuthError("Introspected token lacks a valid subject")

        principal = AuthenticatedPrincipal(sub=raw_sub.strip(), scopes=scopes, claims=dict(document))
        if self._ttl_seconds > 0:
            effective_ttl = min(self._ttl_seconds, exp - now) if exp is not None else self._ttl_seconds
            if effective_ttl > 0:
                with self._lock:
                    self._cache.pop(digest, None)
                    if len(self._cache) >= self._max_cache_entries:
                        del self._cache[next(iter(self._cache))]
                    self._cache[digest] = (now + effective_ttl, principal)
        return principal

    def invalidate(self, token: str | None = None) -> None:
        """Evict one cached token by SHA-256 digest, or clear all cached introspections."""
        with self._lock:
            if token is None:
                self._cache.clear()
            else:
                self._cache.pop(_sha256_digest(token), None)


class OAuthPKCETokenProvider:
    """Client-side OAuth 2.1 Authorization Code + PKCE S256 token provider.

    Generates RFC 7636 PKCE S256 verifiers and challenges, builds authorization URLs,
    validates callback state in constant time, exchanges authorization codes for access
    and refresh tokens, caches/refreshes tokens across concurrent calls, and redacts
    raw secrets and tokens in ``__repr__``.
    """

    __slots__ = (
        "_allow_insecure_localhost",
        "_auth_method",
        "_authorization_endpoint",
        "_authorize_handler",
        "_client",
        "_client_id",
        "_client_secret",
        "_clock",
        "_dns_resolver",
        "_locks",
        "_native_public_client",
        "_pending",
        "_redirect_uri",
        "_refresh_leeway",
        "_resource",
        "_scopes",
        "_token_endpoint",
        "_token_set",
        "_uses_native_client",
    )

    def __init__(
        self,
        *,
        authorization_endpoint: str,
        token_endpoint: str,
        client_id: str,
        redirect_uri: str,
        resource: str | None = None,
        scopes: Sequence[str] = (),
        client_secret: _SecretValue | None = None,
        auth_method: _ClientAuthMethod = "none",
        authorize_handler: _AuthorizeHandler | None = None,
        client: "AsyncHttpRequester | None" = None,
        dns_resolver: _DnsResolver | None = None,
        allow_insecure_localhost: bool = False,
        refresh_leeway_seconds: float = 30.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        _validate_endpoint_url(
            authorization_endpoint,
            allow_insecure_localhost=allow_insecure_localhost,
            label="OAuthPKCETokenProvider.authorization_endpoint",
        )
        _validate_endpoint_url(
            token_endpoint,
            allow_insecure_localhost=allow_insecure_localhost,
            label="OAuthPKCETokenProvider.token_endpoint",
        )
        if resource is not None:
            _validate_endpoint_url(
                resource,
                allow_insecure_localhost=allow_insecure_localhost,
                label="OAuthPKCETokenProvider.resource",
            )
        if not client_id.strip() or contains_control_or_whitespace(client_id):
            raise MCPAuthError("OAuthPKCETokenProvider.client_id must be non-empty")
        _validate_client_redirect_uri(redirect_uri)
        if auth_method not in _DCR_AUTH_METHODS:
            raise MCPAuthError("Unsupported OAuthPKCETokenProvider auth_method")
        if auth_method != "none" and client_secret is None:
            raise MCPAuthError("Confidential OAuthPKCETokenProvider requires client_secret")
        if not math.isfinite(refresh_leeway_seconds) or refresh_leeway_seconds < 0:
            raise MCPAuthError("OAuthPKCETokenProvider.refresh_leeway_seconds must be non-negative")

        self._authorization_endpoint = authorization_endpoint
        self._token_endpoint = token_endpoint
        self._client_id = client_id
        self._redirect_uri = redirect_uri
        self._resource = resource
        self._scopes = _normalize_scopes(tuple(scopes))
        self._client_secret = client_secret
        self._auth_method: _ClientAuthMethod = auth_method
        self._authorize_handler = authorize_handler
        self._allow_insecure_localhost = allow_insecure_localhost
        self._client, self._uses_native_client = _build_requester(
            client,
            allow_insecure_localhost=allow_insecure_localhost,
        )
        self._native_public_client = client is None and self._uses_native_client and not allow_insecure_localhost
        self._dns_resolver = dns_resolver
        self._refresh_leeway = float(refresh_leeway_seconds)
        self._clock = clock
        self._pending: dict[str, PKCEAuthorizationRequest] = {}
        self._token_set: OAuthTokenSet | None = None
        self._locks: dict[asyncio.AbstractEventLoop, asyncio.Lock] = {}

    @property
    def client_id(self) -> str:
        """Return the registered OAuth client identifier."""
        return self._client_id

    @property
    def redirect_uri(self) -> str:
        """Return the configured OAuth redirect URI."""
        return self._redirect_uri

    @property
    def has_token(self) -> bool:
        """Return True when a non-expired access token is currently cached."""
        cached = self._token_set
        return cached is not None and (cached.expires_at - self._refresh_leeway) > self._clock()

    def __repr__(self) -> str:
        """Render provider summary with tokens, secrets, and PKCE verifiers redacted."""
        return (
            f"OAuthPKCETokenProvider(client_id={self._client_id!r}, "
            f"authorization_endpoint={self._authorization_endpoint!r}, "
            f"token_endpoint={self._token_endpoint!r}, "
            f"has_token={self.has_token!r})"
        )

    def build_authorization_request(
        self,
        *,
        scopes: Sequence[str] | None = None,
        state: str | None = None,
        code_verifier: str | None = None,
        extra_params: Mapping[str, str] | None = None,
    ) -> PKCEAuthorizationRequest:
        """Create and record an Authorization Code + PKCE S256 request."""
        effective_scopes = _normalize_scopes(tuple(scopes)) if scopes is not None else self._scopes
        verifier = code_verifier if code_verifier is not None else generate_pkce_verifier()
        challenge = derive_pkce_challenge(verifier)
        resolved_state = state if state is not None else secrets.token_urlsafe(24)
        if not resolved_state or contains_control_or_whitespace(resolved_state):
            raise MCPAuthError("OAuth state must be a non-empty string without whitespace")

        query_params: dict[str, str] = {
            "response_type": "code",
            "client_id": self._client_id,
            "redirect_uri": self._redirect_uri,
            "code_challenge": challenge,
            "code_challenge_method": PKCE_METHOD_S256,
            "state": resolved_state,
        }
        if effective_scopes:
            query_params["scope"] = " ".join(effective_scopes)
        if self._resource is not None:
            query_params["resource"] = self._resource
        if extra_params:
            for key, value in extra_params.items():
                if key not in query_params:
                    query_params[key] = value

        auth_req = PKCEAuthorizationRequest(
            authorization_url=_append_query_params(self._authorization_endpoint, query_params),
            state=resolved_state,
            code_verifier=verifier,
            code_challenge=challenge,
            redirect_uri=self._redirect_uri,
            scopes=effective_scopes,
        )
        if len(self._pending) >= 64:
            del self._pending[next(iter(self._pending))]
        self._pending[resolved_state] = auth_req
        return auth_req

    async def exchange_code(
        self,
        code: str,
        *,
        state: str | None = None,
        code_verifier: str | None = None,
    ) -> OAuthTokenSet:
        """Exchange an authorization code and PKCE S256 verifier for tokens."""
        if not code or contains_control_or_whitespace(code):
            raise MCPAuthError("Invalid OAuth authorization code")

        matched_req = self._consume_pending_request(state)
        verifier = (
            code_verifier
            if code_verifier is not None
            else (matched_req.code_verifier if matched_req is not None else None)
        )
        if verifier is None:
            raise MCPAuthError("Missing PKCE code_verifier for authorization code exchange")
        derive_pkce_challenge(verifier)

        form: dict[str, str] = {
            "grant_type": "authorization_code",
            "code": code,
            "redirect_uri": self._redirect_uri,
            "code_verifier": verifier,
        }
        if self._resource is not None:
            form["resource"] = self._resource
        token_set = await self._request_tokens(form, fallback_refresh_token=None)
        self._token_set = token_set
        return token_set

    async def handle_callback_url(self, callback_url: str) -> OAuthTokenSet:
        """Parse an authorization callback URL, verify state, and exchange its code."""
        parts = urlsplit(callback_url)
        params = _parse_single_value_params(parts.query)
        if params.get("error"):
            raise MCPAuthError("OAuth authorization callback returned an error")
        code = params.get("code", "")
        state = params.get("state")
        if not code:
            raise MCPAuthError("OAuth authorization callback omitted code")
        return await self.exchange_code(code, state=state)

    async def refresh(self, *, scopes: Sequence[str] | None = None) -> OAuthTokenSet:
        """Refresh the cached access token using the stored ``refresh_token``."""
        current = self._token_set
        if current is None or not current.refresh_token:
            raise MCPAuthError("No OAuth refresh_token is available")
        form: dict[str, str] = {
            "grant_type": "refresh_token",
            "refresh_token": current.refresh_token,
        }
        if self._resource is not None:
            form["resource"] = self._resource
        if scopes is not None:
            normalized = _normalize_scopes(tuple(scopes))
            if normalized:
                form["scope"] = " ".join(normalized)
        token_set = await self._request_tokens(form, fallback_refresh_token=current.refresh_token)
        self._token_set = token_set
        return token_set

    async def invalidate(self) -> None:
        """Discard cached access/refresh tokens and pending PKCE authorization requests."""
        self._token_set = None
        self._pending.clear()

    async def __call__(self) -> str:
        """Return a valid Bearer access token, refreshing or driving PKCE authorization as needed."""
        cached = self._token_set
        if cached is not None and (cached.expires_at - self._refresh_leeway) > self._clock():
            return cached.access_token
        async with _get_loop_lock(self._locks):
            cached = self._token_set
            if cached is not None and (cached.expires_at - self._refresh_leeway) > self._clock():
                return cached.access_token
            if cached is not None and cached.refresh_token:
                refreshed = await self.refresh()
                return refreshed.access_token
            if self._authorize_handler is not None:
                auth_req = self.build_authorization_request()
                outcome = await self._authorize_handler(auth_req)
                if isinstance(outcome, str):
                    if "://" in outcome or "?" in outcome:
                        issued = await self.handle_callback_url(outcome)
                    else:
                        issued = await self.exchange_code(outcome, state=auth_req.state)
                else:
                    code, returned_state = outcome
                    issued = await self.exchange_code(code, state=returned_state)
                return issued.access_token
            raise MCPAuthError("No valid OAuth access token available; complete PKCE authorization first")

    def _consume_pending_request(self, state: str | None) -> PKCEAuthorizationRequest | None:
        if state is not None:
            for stored_state in list(self._pending):
                if hmac.compare_digest(stored_state, state):
                    return self._pending.pop(stored_state)
            raise MCPAuthError("OAuth state parameter mismatch")
        if len(self._pending) == 1:
            only_key = next(iter(self._pending))
            return self._pending.pop(only_key)
        return None

    async def _request_tokens(
        self,
        form: dict[str, str],
        *,
        fallback_refresh_token: str | None,
    ) -> OAuthTokenSet:
        await _assert_safe_remote_url(
            self._token_endpoint,
            allow_insecure_localhost=self._allow_insecure_localhost,
            dns_resolver=self._dns_resolver,
            enforce_os_dns=self._uses_native_client,
            native_public_client=self._native_public_client,
            label="token_endpoint",
        )
        headers: dict[str, str] = {
            "Accept": "application/json",
            "Content-Type": "application/x-www-form-urlencoded",
        }
        payload = dict(form)
        if self._auth_method == "none":
            payload["client_id"] = self._client_id
        else:
            if self._client_secret is None:
                raise MCPAuthError("Missing OAuth client_secret")
            secret = await _resolve_secret(self._client_secret)
            if self._auth_method == "client_secret_basic":
                headers["Authorization"] = _format_basic_auth(self._client_id, secret)
            else:
                payload["client_id"] = self._client_id
                payload["client_secret"] = secret

        try:
            response = await self._client.request(
                "POST",
                self._token_endpoint,
                headers=headers,
                body=urlencode(payload).encode(),
            )
        except Exception:
            _logger.debug("OAuth PKCE token request failed", exc_info=True)
            raise MCPAuthError("OAuth token endpoint request failed") from None
        if response.status != 200:
            raise MCPAuthError("OAuth token endpoint rejected token request")
        try:
            document = decode_json(response.content)
        except msgspec.DecodeError:
            raise MCPAuthError("OAuth token endpoint returned invalid JSON") from None
        if not isinstance(document, Mapping):
            raise MCPAuthError("OAuth token endpoint returned an invalid payload")

        access_token = document.get("access_token")
        token_type = document.get("token_type")
        if (
            not isinstance(token_type, str)
            or token_type.lower() != "bearer"
            or not isinstance(access_token, str)
            or not _BEARER_TOKEN_RE.fullmatch(access_token)
        ):
            raise MCPAuthError("OAuth token endpoint did not return a usable Bearer token")

        now = self._clock()
        expires_at = _parse_expires_at(document.get("expires_in"), now)
        if expires_at is None:
            expires_at = now + 3600.0
        raw_refresh = document.get("refresh_token")
        refresh_token = raw_refresh if isinstance(raw_refresh, str) and raw_refresh else fallback_refresh_token
        scopes = _parse_scope_field(document.get("scope")) or self._scopes
        return OAuthTokenSet(
            access_token=access_token,
            token_type="Bearer",
            expires_at=expires_at,
            refresh_token=refresh_token,
            scopes=scopes,
        )
