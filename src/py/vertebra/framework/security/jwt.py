"""HMAC JWT authentication guard, asymmetric JWKS verifier, and Bearer token parser."""

from __future__ import annotations

import math
import threading
import time
from typing import TYPE_CHECKING, Any, TypeGuard

import anyio
import msgspec

from vertebra import _vertebra
from vertebra._vertebra import AsyncHttpClient, HttpClientError, SyncHttpClient
from vertebra.framework.security._principal import JWKSUnavailableError, _principal_from_claims
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json
from vertebra.utils.validation import validate_https_url, validate_strict_audiences

if TYPE_CHECKING:
    from collections.abc import Callable

    from vertebra.framework.security._config import JWKSConfig
    from vertebra.framework.security._principal import AuthenticatedPrincipal
    from vertebra.utils.http_client import AsyncHttpRequester, SyncHttpRequester

__all__ = (
    "JWKSVerifier",
    "JWTAuthGuard",
)


class JWTAuthGuard:
    """Framework-neutral HMAC JWT guard backed by Rust ``JWTGuard``.

    The native guard checks the signature and expiry. Issuer and audience are
    checked here: a token carrying an ``aud`` claim is rejected unless an
    expected audience is configured and the claim names it.
    """

    __slots__ = ("_audience", "_guard", "_issuer", "_scheme")

    def __init__(
        self,
        secret: str | bytes,
        *,
        leeway_secs: int = 60,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
        scheme: str = "Bearer",
    ) -> None:
        """Initialize the HMAC JWT guard with secret bytes, clock leeway, and optional issuer/audience."""
        secret_bytes = secret.encode("utf-8") if isinstance(secret, str) else bytes(secret)
        self._guard = _vertebra.JWTGuard(secret_bytes, int(leeway_secs))
        self._issuer = issuer
        self._audience = audience
        self._scheme = scheme.lower()

    @property
    def issuer(self) -> str | None:
        """Expected ``iss`` claim value, or None when issuer verification is disabled."""
        return self._issuer

    @property
    def audience(self) -> str | tuple[str, ...] | None:
        """Accepted ``aud`` claim value or tuple, or None when tokens must omit ``aud``."""
        return self._audience

    def verify_token(
        self,
        token: str,
        *,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
    ) -> AuthenticatedPrincipal:
        """Validate an HMAC JWT string and return an ``AuthenticatedPrincipal``.

        ``issuer`` and ``audience`` set the expected values for this call and
        default to the ones the guard was constructed with.
        """
        raw_token: object = token
        if not isinstance(raw_token, str) or not raw_token.strip():
            msg = "JWT token must be a non-empty string"
            raise ValueError(msg)
        payload_json = self._guard.validate(raw_token.strip())
        try:
            claims = decode_json(payload_json)
        except msgspec.DecodeError as exc:
            msg = f"Invalid JWT claims payload: {exc}"
            raise ValueError(msg) from exc
        if not isinstance(claims, dict):
            msg = "Decoded JWT claims must be a JSON object"
            raise ValueError(msg)
        expected_issuer = issuer if issuer is not None else self._issuer
        if expected_issuer is not None and claims.get("iss") != expected_issuer:
            msg = "Invalid JWT issuer"
            raise ValueError(msg)
        expected_audience = audience if audience is not None else self._audience
        audience_claim = claims.get("aud")
        if expected_audience is None:
            audience_accepted = audience_claim is None
        else:
            allowed = (expected_audience,) if isinstance(expected_audience, str) else expected_audience
            audience_accepted = _audience_matches(audience_claim, allowed)
        if not audience_accepted:
            msg = "Invalid JWT audience"
            raise ValueError(msg)
        return _principal_from_claims(claims)

    def verify_header(
        self,
        header_value: str | None,
        *,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
    ) -> AuthenticatedPrincipal | None:
        """Validate an Authorization header, returning None when absent/non-Bearer or raising ValueError.

        ``issuer`` and ``audience`` are passed to ``verify_token``.
        """
        token = _extract_bearer_token(header_value, scheme=self._scheme)
        if token is None:
            return None
        return self.verify_token(token, issuer=issuer, audience=audience)


class JWKSVerifier:
    """Asymmetric JWT verifier using PyJWT/cryptography, TTL caching, and single-flight kid rotation."""

    __slots__ = (
        "_algorithms",
        "_async_client",
        "_async_lock",
        "_clock",
        "_config",
        "_fetched_at",
        "_jwk_set",
        "_jwt_mod",
        "_last_refresh_attempt",
        "_owns_async_client",
        "_owns_sync_client",
        "_sync_client",
        "_sync_lock",
    )

    def __init__(
        self,
        config: JWKSConfig,
        *,
        async_client: AsyncHttpRequester | None = None,
        sync_client: SyncHttpRequester | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        """Initialize the JWKS verifier with configuration, optional HTTP clients, and clock."""
        validate_https_url(
            config.jwks_url,
            allow_loopback_http=config.allow_loopback_http,
            label="JWKSConfig.jwks_url",
        )
        if config.audience is not None:
            validate_strict_audiences(config.audience, label="JWKSConfig.audience")
        if config.max_jwks_bytes < 1:
            msg = "JWKSConfig.max_jwks_bytes must be positive"
            raise ValueError(msg)
        if config.max_token_bytes < 1:
            msg = "JWKSConfig.max_token_bytes must be positive"
            raise ValueError(msg)
        if config.max_lifetime_seconds is not None and config.max_lifetime_seconds <= 0:
            msg = "JWKSConfig.max_lifetime_seconds must be positive when set"
            raise ValueError(msg)
        self._jwt_mod = ensure_module("jwt", install_package="pyjwt[crypto]")
        allowed_algs = tuple(alg for alg in config.algorithms if alg.strip().lower() != "none")
        if not allowed_algs:
            msg = "JWKSConfig.algorithms must include at least one non-'none' algorithm"
            raise ValueError(msg)
        self._config = config
        self._algorithms = allowed_algs
        self._async_client = async_client
        self._sync_client = sync_client
        self._owns_async_client = async_client is None
        self._owns_sync_client = sync_client is None
        self._clock: Callable[[], float] = clock or time.monotonic
        self._jwk_set: Any = None
        self._fetched_at: float | None = None
        self._last_refresh_attempt: float | None = None
        self._async_lock = anyio.Lock()
        self._sync_lock = threading.Lock()

    @property
    def config(self) -> JWKSConfig:
        """Active ``JWKSConfig`` governing key caching and claim validation."""
        return self._config

    async def verify_token(
        self,
        token: str,
        *,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
    ) -> AuthenticatedPrincipal:
        """Asynchronously verify a JWT against cached or refreshed JWKS keys.

        ``issuer`` and ``audience`` set the expected values for this call and
        default to the verifier's configuration. A token that carries an ``aud``
        claim is rejected when no audience is expected.
        """
        alg, kid, signing_key = self._prepare_token_lookup(token)
        if signing_key is None:
            async with self._async_lock:
                now = self._clock()
                if not self._is_cache_valid(now):
                    await self._fetch_jwks_async(now)
                signing_key = self._lookup_key(kid)
                if signing_key is None and self._can_refresh(now):
                    await self._fetch_jwks_async(now)
                    signing_key = self._lookup_key(kid)
        return self._decode_with_key(token, signing_key, alg, kid, issuer, audience)

    def verify_token_sync(
        self,
        token: str,
        *,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
    ) -> AuthenticatedPrincipal:
        """Synchronously verify a JWT against cached or refreshed JWKS keys.

        ``issuer`` and ``audience`` set the expected values for this call and
        default to the verifier's configuration. A token that carries an ``aud``
        claim is rejected when no audience is expected.
        """
        alg, kid, signing_key = self._prepare_token_lookup(token)
        if signing_key is None:
            with self._sync_lock:
                now = self._clock()
                if not self._is_cache_valid(now):
                    self._fetch_jwks_sync(now)
                signing_key = self._lookup_key(kid)
                if signing_key is None and self._can_refresh(now):
                    self._fetch_jwks_sync(now)
                    signing_key = self._lookup_key(kid)
        return self._decode_with_key(token, signing_key, alg, kid, issuer, audience)

    async def verify_header(
        self,
        header_value: str | None,
        *,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
    ) -> AuthenticatedPrincipal | None:
        """Verify an Authorization Bearer header, returning None when absent or non-Bearer.

        ``issuer`` and ``audience`` are passed to ``verify_token``.
        """
        token = _extract_bearer_token(header_value)
        if token is None:
            return None
        return await self.verify_token(token, issuer=issuer, audience=audience)

    async def refresh(self, force: bool = False) -> None:
        """Refresh the cached JWKS document when expired or when ``force=True``."""
        async with self._async_lock:
            now = self._clock()
            if not force and self._is_cache_valid(now):
                return
            await self._fetch_jwks_async(now)

    async def aclose(self) -> None:
        """Close the internally managed async HTTP client if present."""
        if self._owns_async_client and self._async_client is not None:
            client, self._async_client = self._async_client, None
            if isinstance(client, AsyncHttpClient):
                client.close()

    def close(self) -> None:
        """Close the internally managed sync HTTP client if present."""
        if self._owns_sync_client and self._sync_client is not None:
            client, self._sync_client = self._sync_client, None
            if isinstance(client, SyncHttpClient):
                client.close()

    def _is_cache_valid(self, now: float) -> bool:
        if self._jwk_set is None or self._fetched_at is None:
            return False
        return (now - self._fetched_at) < self._config.cache_ttl_seconds

    def _can_refresh(self, now: float) -> bool:
        if self._last_refresh_attempt is None:
            return True
        return (now - self._last_refresh_attempt) >= self._config.min_refresh_interval_seconds

    def _prepare_token_lookup(self, token: str) -> tuple[str, str | None, Any]:
        raw_token: object = token
        if not isinstance(raw_token, str) or not raw_token.strip():
            msg = "JWT token must be a non-empty string"
            raise ValueError(msg)
        alg, kid = self._parse_unverified_header(raw_token)
        now = self._clock()
        signing_key = self._lookup_key(kid) if self._is_cache_valid(now) else None
        return alg, kid, signing_key

    def _parse_unverified_header(self, token: str) -> tuple[str, str | None]:
        if len(token.encode("utf-8")) > self._config.max_token_bytes:
            msg = f"JWT token exceeds maximum size of {self._config.max_token_bytes} bytes"
            raise ValueError(msg)
        try:
            header = self._jwt_mod.get_unverified_header(token)
        except Exception as exc:
            msg = f"Invalid JWT header: {exc}"
            raise ValueError(msg) from exc
        alg = header.get("alg")
        if not isinstance(alg, str) or alg.strip().lower() == "none" or alg not in self._algorithms:
            msg = f"Disallowed JWT algorithm: {alg!r}"
            raise ValueError(msg)
        raw_kid = header.get("kid")
        kid = str(raw_kid) if raw_kid is not None else None
        return alg, kid

    def _lookup_key(self, kid: str | None) -> Any:
        jwk_set = self._jwk_set
        if jwk_set is None:
            return None
        keys = jwk_set.keys
        if kid is not None:
            for key in keys:
                if key.key_id == kid:
                    return key
            return None
        if len(keys) == 1:
            return keys[0]
        return None

    async def _fetch_jwks_async(self, now: float) -> None:
        self._last_refresh_attempt = now
        if self._async_client is None:
            self._async_client = AsyncHttpClient(
                timeout_s=self._config.request_timeout_seconds,
                follow_redirects=False,
                trust_env=False,
                max_response_bytes=self._config.max_jwks_bytes,
            )
        try:
            response = await self._async_client.request(
                "GET", self._config.jwks_url, headers={"Accept": "application/json"}
            )
            response.raise_for_status()
        except HttpClientError as exc:
            msg = f"Failed to fetch JWKS from {self._config.jwks_url}: {exc}"
            raise JWKSUnavailableError(msg) from exc
        self._update_jwk_set(response.content, now)

    def _fetch_jwks_sync(self, now: float) -> None:
        self._last_refresh_attempt = now
        if self._sync_client is None:
            self._sync_client = SyncHttpClient(
                timeout_s=self._config.request_timeout_seconds,
                follow_redirects=False,
                trust_env=False,
                max_response_bytes=self._config.max_jwks_bytes,
            )
        try:
            response = self._sync_client.request("GET", self._config.jwks_url, headers={"Accept": "application/json"})
            response.raise_for_status()
        except HttpClientError as exc:
            msg = f"Failed to fetch JWKS from {self._config.jwks_url}: {exc}"
            raise JWKSUnavailableError(msg) from exc
        self._update_jwk_set(response.content, now)

    def _update_jwk_set(self, payload_bytes: bytes, now: float) -> None:
        if len(payload_bytes) > self._config.max_jwks_bytes:
            msg = f"JWKS response from {self._config.jwks_url} exceeded {self._config.max_jwks_bytes} bytes"
            raise ValueError(msg)
        try:
            doc = decode_json(payload_bytes)
        except msgspec.DecodeError as exc:
            msg = f"Invalid JWKS JSON document from {self._config.jwks_url}: {exc}"
            raise ValueError(msg) from exc
        if not isinstance(doc, dict) or not isinstance(doc.get("keys"), list):
            msg = f"Invalid JWKS payload from {self._config.jwks_url}: expected object with 'keys' list"
            raise ValueError(msg)
        try:
            jwk_set = self._jwt_mod.PyJWKSet.from_dict(doc)
        except Exception as exc:
            msg = f"Failed to parse JWKS keys from {self._config.jwks_url}: {exc}"
            raise ValueError(msg) from exc
        self._jwk_set = jwk_set
        self._fetched_at = now

    def _decode_with_key(
        self,
        token: str,
        signing_key: Any,
        alg: str,
        kid: str | None,
        issuer: str | None,
        audience: str | tuple[str, ...] | None,
    ) -> AuthenticatedPrincipal:
        """Decode a token, checking key presence, audience, optional lifetime ceiling, and subject presence."""
        if signing_key is None:
            msg = f"Unrecognized JWKS key id: {kid!r}"
            raise ValueError(msg)
        expected_issuer = issuer if issuer is not None else self._config.issuer
        expected_audience = audience if audience is not None else self._config.audience
        required_claims: list[str] = []
        if self._config.max_lifetime_seconds is not None:
            required_claims.extend(("exp", "iat"))
        options: dict[str, Any] = {
            "verify_signature": True,
            "verify_exp": True,
            "verify_nbf": True,
            "verify_iss": expected_issuer is not None,
            "verify_aud": True,
        }
        if required_claims:
            options["require"] = required_claims
        try:
            claims = self._jwt_mod.decode(
                token,
                signing_key.key,
                algorithms=[alg],
                issuer=expected_issuer,
                audience=expected_audience,
                leeway=self._config.leeway_seconds,
                options=options,
            )
        except Exception as exc:
            msg = f"JWT verification failed: {exc}"
            raise ValueError(msg) from exc
        if not isinstance(claims, dict):
            msg = "Decoded JWT claims must be a mapping"
            raise ValueError(msg)
        if self._config.max_lifetime_seconds is not None:
            iat = claims.get("iat")
            exp = claims.get("exp")
            if not _is_finite_numeric(iat) or not _is_finite_numeric(exp):
                msg = "JWT verification failed: missing numeric iat or exp claim"
                raise ValueError(msg)
            lifetime = float(exp) - float(iat)
            if lifetime < 0 or lifetime > self._config.max_lifetime_seconds:
                msg = "JWT verification failed: token lifetime exceeds configured maximum"
                raise ValueError(msg)
        if self._config.subject_required:
            raw_sub = claims.get("sub")
            if not isinstance(raw_sub, str) or not raw_sub.strip():
                msg = "JWT verification failed: missing required subject claim"
                raise ValueError(msg)
        return _principal_from_claims(claims)


def _extract_bearer_token(header_value: str | None, *, scheme: str = "bearer") -> str | None:
    """Extract the token from an Authorization header matching ``scheme``, or return None."""
    if not header_value or not isinstance(header_value, str):
        return None
    parts = header_value.strip().split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != scheme:
        return None
    token = parts[1].strip()
    if not token:
        msg = "Empty Bearer token in Authorization header"
        raise ValueError(msg)
    return token


def _audience_matches(audience_claim: Any, allowed: tuple[str, ...]) -> bool:
    """Return True when an ``aud`` claim is an allowed string or a list holding at least one allowed entry."""
    if isinstance(audience_claim, str):
        return audience_claim in allowed
    if isinstance(audience_claim, list | tuple):
        return any(item in allowed for item in audience_claim)
    return False


def _is_finite_numeric(value: Any) -> TypeGuard[int | float]:
    """Return True when ``value`` is a non-bool integer or finite float."""
    return type(value) is int or (isinstance(value, float) and math.isfinite(value))
