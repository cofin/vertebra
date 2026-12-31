"""HMAC JWT authentication guard, asymmetric JWKS verifier, and Bearer token parser."""

import asyncio
import base64
import math
import threading
import time
from typing import TYPE_CHECKING, Any, Final, Literal, TypeGuard

import msgspec

from vertebra import _vertebra
from vertebra._vertebra import AsyncHttpClient, HttpClientError, SyncHttpClient
from vertebra.framework.exceptions import NotAuthorizedException, ServiceUnavailableException
from vertebra.framework.security.principal import JWKSUnavailableError, principal_from_claims
from vertebra.framework.security.revocation import (
    AccessTokenRevocationStore,
    RevocationUnavailable,
    RevocationUnavailableError,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import SyncLoopShardedResource
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json
from vertebra.utils.validation import validate_https_url, validate_strict_audiences

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from vertebra.framework.security.config import JWKSConfig
    from vertebra.framework.security.principal import AuthenticatedPrincipal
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

    __slots__ = ("_audience", "_guard", "_issuer", "_require_jti", "_revocation", "_scheme")

    def __init__(
        self,
        secret: str | bytes,
        *,
        leeway_secs: int = 60,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
        scheme: str = "Bearer",
        revocation: AccessTokenRevocationStore | None = None,
        require_jti: bool = False,
    ) -> None:
        """Initialize the HMAC JWT guard with secret bytes, clock leeway, and optional issuer, audience, or revocation."""
        if isinstance(secret, str):
            if not secret.strip():
                msg = "JWTAuthGuard secret must be a non-blank string or bytes value"
                raise ValueError(msg)
            secret_bytes = secret.encode("utf-8")
        else:
            secret_bytes = bytes(secret)
            if not secret_bytes.strip():
                msg = "JWTAuthGuard secret must be a non-blank string or bytes value"
                raise ValueError(msg)
        if len(secret_bytes) < _MIN_HMAC_SECRET_BYTES:
            msg = f"JWTAuthGuard secret must be at least {_MIN_HMAC_SECRET_BYTES} bytes"
            raise ValueError(msg)
        self._guard = _vertebra.JWTGuard(secret_bytes, int(leeway_secs))
        self._issuer = issuer
        self._audience = audience
        self._scheme = scheme.lower()
        self._revocation = revocation
        self._require_jti = bool(require_jti) or revocation is not None

    @property
    def issuer(self) -> str | None:
        """Expected ``iss`` claim value, or None when issuer verification is disabled."""
        return self._issuer

    @property
    def audience(self) -> str | tuple[str, ...] | None:
        """Accepted ``aud`` claim value or tuple, or None when tokens must omit ``aud``."""
        return self._audience

    @property
    def revocation(self) -> AccessTokenRevocationStore | None:
        """Configured async access-token JTI revocation store, or None when disabled."""
        return self._revocation

    @property
    def require_jti(self) -> bool:
        """Whether every verified token must carry a non-empty string ``jti`` claim."""
        return self._require_jti

    def verify_token(
        self,
        token: str,
        *,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
    ) -> "AuthenticatedPrincipal":
        """Validate an HMAC JWT string synchronously and return an ``AuthenticatedPrincipal``.

        ``issuer`` and ``audience`` set the expected values for this call and
        default to the ones the guard was constructed with.
        """
        if self._revocation is not None:
            msg = "JWTAuthGuard with revocation configured requires async verification via verify_token_async()"
            raise ImproperConfigurationError(msg)
        claims = self._verify_claims_sync(token, issuer=issuer, audience=audience)
        if self._require_jti:
            _require_jti_claim(claims)
        return principal_from_claims(claims)

    async def verify_token_async(
        self,
        token: str,
        *,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
        revocation: AccessTokenRevocationStore | None = None,
    ) -> "AuthenticatedPrincipal":
        """Validate an HMAC JWT string asynchronously, enforcing ``jti`` presence and fail-closed revocation."""
        claims = self._verify_claims_sync(token, issuer=issuer, audience=audience)
        effective_revocation = revocation if revocation is not None else self._revocation
        effective_require_jti = self._require_jti or effective_revocation is not None
        await _check_revocation_async(
            claims,
            revocation=effective_revocation,
            require_jti=effective_require_jti,
        )
        return principal_from_claims(claims)

    def verify_header(
        self,
        header_value: str | None,
        *,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
    ) -> "AuthenticatedPrincipal | None":
        """Validate an Authorization header synchronously, returning None when absent/non-Bearer or raising ValueError.

        ``issuer`` and ``audience`` are passed to ``verify_token``.
        """
        if self._revocation is not None:
            msg = "JWTAuthGuard with revocation configured requires async verification via verify_header_async()"
            raise ImproperConfigurationError(msg)
        token = _extract_bearer_token(header_value, scheme=self._scheme)
        if token is None:
            return None
        return self.verify_token(token, issuer=issuer, audience=audience)

    async def verify_header_async(
        self,
        header_value: str | None,
        *,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
        revocation: AccessTokenRevocationStore | None = None,
    ) -> "AuthenticatedPrincipal | None":
        """Validate an Authorization header asynchronously with optional access-token JTI revocation."""
        token = _extract_bearer_token(header_value, scheme=self._scheme)
        if token is None:
            return None
        return await self.verify_token_async(
            token,
            issuer=issuer,
            audience=audience,
            revocation=revocation,
        )

    def _verify_claims_sync(
        self,
        token: str,
        *,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
    ) -> dict[str, Any]:
        raw_token: Any = token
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
        return claims


class JWKSVerifier:
    """Asymmetric JWT verifier using PyJWT/cryptography, TTL caching, and single-flight kid rotation."""

    __slots__ = (
        "_algorithms",
        "_async_client",
        "_async_locks",
        "_clock",
        "_config",
        "_jwks_snapshot",
        "_jwt_mod",
        "_last_refresh_attempt",
        "_owns_async_client",
        "_owns_sync_client",
        "_require_jti",
        "_revocation",
        "_sync_client",
        "_sync_lock",
    )

    def __init__(
        self,
        config: "JWKSConfig",
        *,
        async_client: "AsyncHttpRequester | None" = None,
        sync_client: "SyncHttpRequester | None" = None,
        clock: "Callable[[], float] | None" = None,
        revocation: AccessTokenRevocationStore | None = None,
        require_jti: bool = False,
    ) -> None:
        """Initialize the JWKS verifier with configuration, optional HTTP clients, clock, and revocation store."""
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
        if not config.algorithms:
            msg = "JWKSConfig.algorithms must include at least one asymmetric signing algorithm"
            raise ValueError(msg)
        disallowed_algs = [alg for alg in config.algorithms if alg not in _ASYMMETRIC_ALGORITHMS]
        if disallowed_algs:
            msg = f"JWKSConfig.algorithms only permits asymmetric algorithms, got disallowed: {disallowed_algs!r}"
            raise ValueError(msg)
        allowed_algs = tuple(dict.fromkeys(config.algorithms))
        self._config = config
        self._algorithms = allowed_algs
        self._async_client = async_client
        self._sync_client = sync_client
        self._owns_async_client = async_client is None
        self._owns_sync_client = sync_client is None
        self._clock: Callable[[], float] = clock or time.monotonic
        self._revocation = revocation
        self._require_jti = bool(require_jti) or revocation is not None
        self._jwks_snapshot: tuple[dict[str, Any], Any, float] | None = None
        self._last_refresh_attempt: float | None = None
        self._async_locks: SyncLoopShardedResource[asyncio.Lock] = SyncLoopShardedResource(asyncio.Lock)
        self._sync_lock = threading.Lock()

    @property
    def config(self) -> "JWKSConfig":
        """Active ``JWKSConfig`` governing key caching and claim validation."""
        return self._config

    @property
    def revocation(self) -> AccessTokenRevocationStore | None:
        """Configured async access-token JTI revocation store, or None when disabled."""
        return self._revocation

    @property
    def require_jti(self) -> bool:
        """Whether every verified token must carry a non-empty string ``jti`` claim."""
        return self._require_jti

    async def verify_token(
        self,
        token: str,
        *,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
        revocation: AccessTokenRevocationStore | None = None,
    ) -> "AuthenticatedPrincipal":
        """Asynchronously verify a JWT against cached or refreshed JWKS keys and optional revocation store.

        ``issuer`` and ``audience`` set the expected values for this call and
        default to the verifier's configuration. A token that carries an ``aud``
        claim is rejected when no audience is expected.
        """
        alg, kid, signing_key = self._prepare_token_lookup(token)
        if signing_key is None:
            async with self._async_locks.get():
                now = self._clock()
                if not self._is_cache_valid(now):
                    await self._fetch_jwks_async(now)
                signing_key = self._lookup_key(kid)
                if signing_key is None and self._can_refresh(now):
                    await self._fetch_jwks_async(now)
                    signing_key = self._lookup_key(kid)
        principal = self._decode_with_key(token, signing_key, alg, kid, issuer, audience)
        effective_revocation = revocation if revocation is not None else self._revocation
        effective_require_jti = self._require_jti or effective_revocation is not None
        await _check_revocation_async(
            principal.claims,
            revocation=effective_revocation,
            require_jti=effective_require_jti,
        )
        return principal

    def verify_token_sync(
        self,
        token: str,
        *,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
    ) -> "AuthenticatedPrincipal":
        """Synchronously verify a JWT against cached or refreshed JWKS keys.

        ``issuer`` and ``audience`` set the expected values for this call and
        default to the verifier's configuration. A token that carries an ``aud``
        claim is rejected when no audience is expected.
        """
        if self._revocation is not None:
            msg = "JWKSVerifier with revocation configured requires async verification via verify_token() or verify_header()"
            raise ImproperConfigurationError(msg)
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
        principal = self._decode_with_key(token, signing_key, alg, kid, issuer, audience)
        if self._require_jti:
            _require_jti_claim(principal.claims)
        return principal

    async def verify_header(
        self,
        header_value: str | None,
        *,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
        revocation: AccessTokenRevocationStore | None = None,
    ) -> "AuthenticatedPrincipal | None":
        """Verify an Authorization Bearer header, returning None when absent or non-Bearer.

        ``issuer``, ``audience``, and ``revocation`` are passed to ``verify_token``.
        """
        token = _extract_bearer_token(header_value)
        if token is None:
            return None
        return await self.verify_token(token, issuer=issuer, audience=audience, revocation=revocation)

    async def refresh(self, force: bool = False) -> None:
        """Refresh the cached JWKS document when expired or when ``force=True``."""
        async with self._async_locks.get():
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
        """Close internally managed sync and async HTTP clients if present."""
        sync_client: Any = None
        async_client: Any = None
        if self._owns_sync_client and self._sync_client is not None:
            sync_client, self._sync_client = self._sync_client, None
        if self._owns_async_client and self._async_client is not None:
            async_client, self._async_client = self._async_client, None
        try:
            if isinstance(sync_client, SyncHttpClient):
                sync_client.close()
        finally:
            if isinstance(async_client, AsyncHttpClient):
                async_client.close()

    def _is_cache_valid(self, now: float) -> bool:
        snapshot = self._jwks_snapshot
        if snapshot is None:
            return False
        return (now - snapshot[2]) < self._config.cache_ttl_seconds

    def _can_refresh(self, now: float) -> bool:
        if self._last_refresh_attempt is None:
            return True
        return (now - self._last_refresh_attempt) >= self._config.min_refresh_interval_seconds

    def _prepare_token_lookup(self, token: str) -> tuple[str, str | None, Any]:
        raw_token: Any = token
        if not isinstance(raw_token, str) or not raw_token.strip():
            msg = "JWT token must be a non-empty string"
            raise ValueError(msg)
        alg, kid = self._parse_unverified_header(raw_token)
        now = self._clock()
        snapshot = self._jwks_snapshot
        if snapshot is not None and (now - snapshot[2]) < self._config.cache_ttl_seconds:
            signing_key = snapshot[0].get(kid) if kid is not None else snapshot[1]
        else:
            signing_key = None
        return alg, kid, signing_key

    def _parse_unverified_header(self, token: str) -> tuple[str, str | None]:
        raw_bytes = token.encode("utf-8")
        if len(raw_bytes) > self._config.max_token_bytes:
            msg = f"JWT token exceeds maximum size of {self._config.max_token_bytes} bytes"
            raise ValueError(msg)
        dot_idx = raw_bytes.find(b".")
        if dot_idx <= 0 or raw_bytes.count(b".") != 2:
            msg = "Invalid JWT header: Not enough segments"
            raise ValueError(msg)
        header_seg = raw_bytes[:dot_idx]
        if b"+" in header_seg or b"/" in header_seg:
            msg = "Invalid JWT header: Invalid base64url encoding"
            raise ValueError(msg)
        rem = len(header_seg) % 4
        if rem:
            header_seg += b"=" * (4 - rem)
        try:
            header = decode_json(base64.b64decode(header_seg, altchars=b"-_", validate=True))
        except Exception as exc:
            msg = f"Invalid JWT header: {exc}"
            raise ValueError(msg) from exc
        if not isinstance(header, dict):
            msg = "Invalid JWT header: header must be a JSON object"
            raise ValueError(msg)
        alg = header.get("alg")
        if not isinstance(alg, str) or alg.strip().lower() == "none" or alg not in self._algorithms:
            msg = f"Disallowed JWT algorithm: {alg!r}"
            raise ValueError(msg)
        raw_kid = header.get("kid")
        if raw_kid is not None and not isinstance(raw_kid, str):
            msg = "Invalid JWT header: Key ID header parameter must be a string"
            raise ValueError(msg)
        return alg, raw_kid

    def _lookup_key(self, kid: str | None) -> Any:
        snapshot = self._jwks_snapshot
        if snapshot is None:
            return None
        if kid is not None:
            return snapshot[0].get(kid)
        return snapshot[1]

    async def _fetch_jwks_async(self, now: float) -> None:
        self._last_refresh_attempt = now
        client = self._async_client
        if client is None:
            policy: Literal["public", "private"] = "private" if self._config.allow_loopback_http else "public"
            client = AsyncHttpClient(
                timeout_s=self._config.request_timeout_seconds,
                follow_redirects=False,
                trust_env=False,
                max_response_bytes=self._config.max_jwks_bytes,
                address_policy=policy,
            )
            self._async_client = client
        try:
            response = await client.request("GET", self._config.jwks_url, headers={"Accept": "application/json"})
            response.raise_for_status()
        except HttpClientError as exc:
            msg = f"Failed to fetch JWKS from {self._config.jwks_url}: {exc}"
            raise JWKSUnavailableError(msg) from exc
        self._update_jwk_set(response.content, now)

    def _fetch_jwks_sync(self, now: float) -> None:
        self._last_refresh_attempt = now
        client = self._sync_client
        if client is None:
            policy: Literal["public", "private"] = "private" if self._config.allow_loopback_http else "public"
            client = SyncHttpClient(
                timeout_s=self._config.request_timeout_seconds,
                follow_redirects=False,
                trust_env=False,
                max_response_bytes=self._config.max_jwks_bytes,
                address_policy=policy,
            )
            self._sync_client = client
        try:
            response = client.request("GET", self._config.jwks_url, headers={"Accept": "application/json"})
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
        keys = jwk_set.keys
        keys_by_kid: dict[str, Any] = {}
        for key in keys:
            key_id = key.key_id
            if key_id is not None and key_id not in keys_by_kid:
                keys_by_kid[key_id] = key
        self._jwks_snapshot = (keys_by_kid, keys[0] if len(keys) == 1 else None, now)

    def _decode_with_key(
        self,
        token: str,
        signing_key: Any,
        alg: str,
        kid: str | None,
        issuer: str | None,
        audience: str | tuple[str, ...] | None,
    ) -> "AuthenticatedPrincipal":
        """Decode a token, checking key presence, audience, optional lifetime ceiling, and subject presence."""
        if signing_key is None:
            msg = f"Unrecognized JWKS key id: {kid!r}"
            raise ValueError(msg)
        expected_issuer = issuer if issuer is not None else self._config.issuer
        expected_audience = audience if audience is not None else self._config.audience
        required_claims: list[str] = []
        if self._config.require_exp or self._config.max_lifetime_seconds is not None:
            required_claims.append("exp")
        if self._config.max_lifetime_seconds is not None:
            required_claims.append("iat")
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
        return principal_from_claims(claims)


_MIN_HMAC_SECRET_BYTES: Final[int] = 32
_ASYMMETRIC_ALGORITHMS: Final[frozenset[str]] = frozenset(
    {"RS256", "RS384", "RS512", "PS256", "PS384", "PS512", "ES256", "ES384", "ES512", "EdDSA"}
)


def _extract_bearer_token(header_value: object, *, scheme: str = "bearer") -> str | None:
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


def _require_jti_claim(claims: "Mapping[str, Any]") -> str:
    """Validate and return a non-empty string ``jti`` claim or raise 401 ``NotAuthorizedException``."""
    raw_jti = claims.get("jti")
    if not isinstance(raw_jti, str) or not raw_jti.strip():
        msg = "Missing required JWT jti claim"
        raise NotAuthorizedException(msg, headers={"WWW-Authenticate": "Bearer"})
    return raw_jti.strip()


async def _check_revocation_async(
    claims: "Mapping[str, Any]",
    *,
    revocation: AccessTokenRevocationStore | None,
    require_jti: bool,
) -> None:
    """Enforce ``jti`` presence and fail-closed access-token revocation checks."""
    if not require_jti and revocation is None:
        return
    jti = _require_jti_claim(claims)
    if revocation is None:
        return
    raw_sub = claims.get("sub")
    subject = raw_sub.strip() if isinstance(raw_sub, str) and raw_sub.strip() else ""
    if not subject:
        msg = "Missing required JWT subject claim for revocation lookup"
        raise NotAuthorizedException(msg, headers={"WWW-Authenticate": "Bearer"})
    try:
        result = await revocation.is_access_token_revoked(jti, subject=subject)
    except ServiceUnavailableException:
        raise
    except Exception as exc:
        msg = "Access token revocation store is unavailable"
        raise RevocationUnavailableError(msg) from exc

    if isinstance(result, RevocationUnavailable):
        headers = {"Retry-After": str(result.retry_after)} if result.retry_after is not None else None
        msg = "Access token revocation store is unavailable"
        raise RevocationUnavailableError(msg, headers=headers)
    if type(result) is not bool:
        msg = "Access token revocation store returned a non-boolean result"
        raise RevocationUnavailableError(msg)
    if result:
        msg = "Access token has been revoked"
        raise NotAuthorizedException(msg, headers={"WWW-Authenticate": "Bearer"})
