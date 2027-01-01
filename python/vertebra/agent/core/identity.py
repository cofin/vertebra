"""Explicit trusted proxy policies and SPIFFE/agent principal helpers for caller identity."""

import ipaddress
import logging
import math
import re
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, Protocol, TypeGuard, runtime_checkable

import msgspec

import vertebra.agent.core.context as context_module
from vertebra._vertebra import HttpClientError, SyncHttpClient
from vertebra.framework.security import AuthenticatedPrincipal, JWKSConfig, JWKSVerifier
from vertebra.utils.concurrency import run_sync
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json
from vertebra.utils.validation import (
    FrozenDict,
    contains_control_or_whitespace,
    validate_https_url,
    validate_strict_audiences,
)

if TYPE_CHECKING:
    from vertebra.agent.core.context import CallerIdentity
    from vertebra.agent.mcp.oauth_proxy.verifiers import TokenInfoVerifier
    from vertebra.utils.http_client import AsyncHttpRequester, SyncHttpRequester

__all__ = [
    "AGENT_PRINCIPAL_PREFIXES",
    "IAP_ASSERTION_HEADER",
    "IAP_ISSUER",
    "IAP_PUBLIC_KEY_URL",
    "SPIFFE_URI_PREFIX",
    "AsyncIdentitySource",
    "CallableIdentitySource",
    "CompositeIdentitySource",
    "IapIdentitySource",
    "IdentityRequest",
    "IdentitySource",
    "JwksIdentitySource",
    "MtlsIdentitySource",
    "ParsedSpiffeId",
    "ResolvedIdentitySource",
    "TokenInfoIdentitySource",
    "caller_identity_from_principal",
    "extract_bearer_token",
    "extract_principal_identifier",
    "is_agent_caller",
    "is_agent_principal",
    "is_spiffe_uri",
    "parse_spiffe_uri",
]

logger = logging.getLogger(__name__)

IAP_PUBLIC_KEY_URL: Final[str] = "https://www.gstatic.com/iap/verify/public_key-jwk"
IAP_ISSUER: Final[str] = "https://cloud.google.com/iap"
IAP_ASSERTION_HEADER: Final[str] = "x-goog-iap-jwt-assertion"
SPIFFE_URI_PREFIX: Final[str] = "spiffe://"
AGENT_PRINCIPAL_PREFIXES: Final[tuple[str, ...]] = (
    "principal://agents.global.",
    "principalSet://agents.global.",
    "principal://agents-nonprod.global.",
    "principalSet://agents-nonprod.global.",
)

_DEFAULT_MAX_ASSERTION_BYTES: Final[int] = 16_384
_DEFAULT_MAX_JWKS_BYTES: Final[int] = 1_048_576
_DEFAULT_MAX_LIFETIME_SECONDS: Final[int] = 600
_ASYMMETRIC_ALGORITHMS: Final[frozenset[str]] = frozenset(
    {"RS256", "RS384", "RS512", "PS256", "PS384", "PS512", "ES256", "ES384", "ES512", "EdDSA"}
)
_UNSET: Final[Any] = object()
_SPIFFE_TRUST_DOMAIN_RE: Final[re.Pattern[str]] = re.compile(r"^[a-z0-9._-]{1,255}$")
_SPIFFE_SEGMENT_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9._-]+$")

type _AudienceResolver = Callable[["IdentityRequest"], str | Sequence[str]]


class IdentityRequest(msgspec.Struct, frozen=True, kw_only=True):
    """Normalized request headers, immediate peer, and raw path for an identity policy."""

    headers: Mapping[str, str]
    """Request header mapping; ``LoweredHeaders`` preserves duplicate header detection."""
    peer: str | None = None
    """Immediate network peer IP address when available."""
    raw_path: str | None = None
    """Raw ASCII request target path without consulting Host or forwarded headers."""


class IdentitySource(Protocol):
    """Application policy resolving a caller from trusted request metadata."""

    def resolve(self, request: IdentityRequest) -> "CallerIdentity | None":
        """Resolve identity, or return None when the request establishes none."""
        ...


@runtime_checkable
class AsyncIdentitySource(Protocol):
    """Application policy resolving a caller asynchronously from trusted request metadata."""

    async def resolve_async(self, request: IdentityRequest) -> "CallerIdentity | None":
        """Resolve identity asynchronously, or return None when the request establishes none."""
        ...


class ParsedSpiffeId(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Validated components of a ``spiffe://`` workload identity URI."""

    trust_domain: str
    """Lowercase SPIFFE trust domain component."""
    path: str
    """Normalized workload path beginning with ``/``, or empty string when omitted."""
    uri: str
    """Original validated SPIFFE URI."""


_MTLS_NETWORK_CACHE_MAX: Final[int] = 1024
_mtls_network_cache: dict[tuple[str, ...], tuple[ipaddress.IPv4Network | ipaddress.IPv6Network, ...]] = {}
_mtls_network_lock = threading.Lock()


def _parse_mtls_networks(
    cidrs: tuple[str, ...],
) -> tuple[ipaddress.IPv4Network | ipaddress.IPv6Network, ...]:
    parsed: list[ipaddress.IPv4Network | ipaddress.IPv6Network] = []
    for value in cidrs:
        try:
            parsed.append(ipaddress.ip_network(value, strict=False))
        except ValueError as exc:
            raise ValueError(f"Invalid trusted proxy CIDR: {value!r}") from exc
    networks = tuple(parsed)
    with _mtls_network_lock:
        if len(_mtls_network_cache) >= _MTLS_NETWORK_CACHE_MAX:
            _mtls_network_cache.clear()
        _mtls_network_cache[cidrs] = networks
    return networks


class MtlsIdentitySource(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Trust a certificate subject header only from explicitly configured proxies."""

    trusted_proxies: tuple[str, ...]
    """CIDR blocks identifying immediate proxy peers permitted to assert client certificates."""
    header: str = "x-vertebra-mtls-subject"
    """Lowercased header name carrying the client certificate subject."""

    def __post_init__(self) -> None:
        if not self.trusted_proxies:
            raise ValueError("MtlsIdentitySource requires at least one trusted proxy CIDR")
        _parse_mtls_networks(self.trusted_proxies)
        msgspec.structs.force_setattr(self, "header", self.header.lower())

    def resolve(self, request: IdentityRequest) -> "CallerIdentity | None":
        """Resolve the certificate subject only for peers inside trusted networks."""
        if not request.peer or not (subject := request.headers.get(self.header)):
            return None
        try:
            peer = ipaddress.ip_address(request.peer)
        except ValueError:
            return None
        networks = _mtls_network_cache.get(self.trusted_proxies)
        if networks is None:
            networks = _parse_mtls_networks(self.trusted_proxies)
        if any(peer in network for network in networks):
            return context_module.CallerIdentity(client_cert_subject=subject, auth_scheme="mtls")
        return None


class CallableIdentitySource(msgspec.Struct, frozen=True, kw_only=True):
    """Delegate caller resolution to an application-owned synchronous policy."""

    resolver: "Callable[[IdentityRequest], CallerIdentity | None]"
    """Synchronous callback returning a ``CallerIdentity`` or ``None``."""

    def __post_init__(self) -> None:
        if not callable(self.resolver):
            raise TypeError("CallableIdentitySource.resolver must be callable")

    def resolve(self, request: IdentityRequest) -> "CallerIdentity | None":
        """Resolve identity with the configured application policy."""
        return self.resolver(request)


class ResolvedIdentitySource:
    """IdentitySource wrapper returning a caller identity already resolved for one HTTP request."""

    __slots__ = ("_identity",)

    def __init__(self, source: "CallerIdentity | None") -> None:
        self._identity = source

    def resolve(self, request: IdentityRequest) -> "CallerIdentity | None":
        """Return the pre-resolved caller identity."""
        return self._identity


class IapIdentitySource:
    """Verify reverse-proxy or Identity-Aware Proxy asymmetric JWT assertion headers."""

    def __init__(
        self,
        audience: str | Sequence[str] | _AudienceResolver,
        *,
        header_name: str = IAP_ASSERTION_HEADER,
        issuer: str = IAP_ISSUER,
        key_url: str = IAP_PUBLIC_KEY_URL,
        key_cache_seconds: float = 3600.0,
        jwks: Mapping[str, Any] | None = None,
        min_refresh_interval_seconds: float = 5.0,
        max_assertion_bytes: int = _DEFAULT_MAX_ASSERTION_BYTES,
        max_jwks_bytes: int = _DEFAULT_MAX_JWKS_BYTES,
        max_lifetime_seconds: int | None = _DEFAULT_MAX_LIFETIME_SECONDS,
        subject_required: bool = True,
        additional_claim_names: tuple[str, ...] = (),
        algorithms: tuple[str, ...] = ("ES256",),
        allow_loopback_http: bool = False,
        sync_client: "SyncHttpRequester | None" = None,
    ) -> None:
        """Configure IAP audience, header, issuer, JWK endpoint, limits, and federated claim options."""
        if callable(audience):
            self.audience: str | tuple[str, ...] | _AudienceResolver = audience
        elif isinstance(audience, str):
            self.audience = _validate_iap_audience(audience)
        else:
            validated_list = tuple(dict.fromkeys(_validate_iap_audience(item) for item in audience))
            if not validated_list:
                msg = f"Invalid IAP audience {audience!r}; expected at least one entry"
                raise ValueError(msg)
            self.audience = validated_list

        if not header_name or not header_name.isascii() or contains_control_or_whitespace(header_name):
            msg = "header_name must be a non-empty ASCII token without whitespace or control characters"
            raise ValueError(msg)

        validate_https_url(issuer, allow_loopback_http=allow_loopback_http, label="issuer")
        validate_https_url(key_url, allow_loopback_http=allow_loopback_http, label="key_url")

        if key_cache_seconds < 0:
            msg = "key_cache_seconds must be non-negative"
            raise ValueError(msg)
        if min_refresh_interval_seconds < 0:
            msg = "min_refresh_interval_seconds must be non-negative"
            raise ValueError(msg)
        if max_assertion_bytes < 1:
            msg = "max_assertion_bytes must be positive"
            raise ValueError(msg)
        if max_jwks_bytes < 1:
            msg = "max_jwks_bytes must be positive"
            raise ValueError(msg)
        if max_lifetime_seconds is not None and max_lifetime_seconds <= 0:
            msg = "max_lifetime_seconds must be positive when configured"
            raise ValueError(msg)
        if not algorithms:
            msg = "algorithms must include at least one asymmetric signing algorithm"
            raise ValueError(msg)
        disallowed_algs = [alg for alg in algorithms if alg not in _ASYMMETRIC_ALGORITHMS]
        if disallowed_algs:
            msg = f"algorithms only permits asymmetric algorithms, got disallowed: {disallowed_algs!r}"
            raise ValueError(msg)
        allowed_algs = tuple(dict.fromkeys(algorithms))

        self.header_name = header_name.lower()
        self.issuer = issuer
        self.key_url = key_url
        self.allow_loopback_http = bool(allow_loopback_http)
        self.key_cache_seconds = float(key_cache_seconds)
        self.min_refresh_interval_seconds = float(min_refresh_interval_seconds)
        self.max_assertion_bytes = int(max_assertion_bytes)
        self.max_jwks_bytes = int(max_jwks_bytes)
        self.max_lifetime_seconds = int(max_lifetime_seconds) if max_lifetime_seconds is not None else None
        self.subject_required = bool(subject_required)
        self.additional_claim_names = tuple(dict.fromkeys(additional_claim_names))
        self.algorithms = allowed_algs
        self.jwks: dict[str, Any] | None = dict(jwks) if jwks is not None else None
        self._sync_client: SyncHttpRequester | None = sync_client
        self._owns_sync_client = sync_client is None
        self._lock = threading.Lock()
        self._cached_jwks: dict[str, Any] = {}
        self._cached_at: float = 0.0
        self._last_refresh_attempt: float | None = None
        required_claims = ["exp", "aud", "iss"]
        if self.subject_required:
            required_claims.append("sub")
        if self.max_lifetime_seconds is not None:
            required_claims.append("iat")
        self._required_claims: tuple[str, ...] = tuple(required_claims)
        self._decode_options: dict[str, Any] = {"require": list(self._required_claims)}
        if self.jwks is not None:
            self._cached_jwks = self._index_jwks(self.jwks)

    def close(self) -> None:
        """Close the internally managed synchronous HTTP client if present."""
        if self._owns_sync_client and self._sync_client is not None:
            client, self._sync_client = self._sync_client, None
            if isinstance(client, SyncHttpClient):
                client.close()

    def resolve(self, request: IdentityRequest) -> "CallerIdentity | None":
        """Verify the configured assertion header and return a verified CallerIdentity."""
        prepared = self._prepare_assertion(request)
        if prepared is None:
            return None
        jwt_mod, assertion, alg, kid, expected_audiences = prepared
        signing_key = self._resolve_jwk(kid)
        if signing_key is None:
            return None
        return self._decode_and_build_identity(jwt_mod, assertion, signing_key, alg, expected_audiences)

    async def resolve_async(self, request: IdentityRequest) -> "CallerIdentity | None":
        """Verify the assertion header asynchronously, staying on the event loop on warm JWK hits."""
        prepared = self._prepare_assertion(request)
        if prepared is None:
            return None
        jwt_mod, assertion, alg, kid, expected_audiences = prepared
        signing_key = await self._resolve_jwk_async(kid)
        if signing_key is None:
            return None
        return self._decode_and_build_identity(jwt_mod, assertion, signing_key, alg, expected_audiences)

    def _prepare_assertion(self, request: IdentityRequest) -> tuple[Any, str, str, str, tuple[str, ...]] | None:
        jwt_mod = ensure_module(
            "jwt",
            package="pyjwt",
            install_package="pyjwt[crypto]",
        )
        headers = request.headers
        assertion: str | None = None
        if isinstance(headers, context_module.LoweredHeaders):
            if self.header_name in headers.duplicates:
                return None
            raw_assertion = headers.get(self.header_name)
            if raw_assertion:
                assertion = raw_assertion.strip()
        else:
            duplicates = getattr(headers, "duplicates", ())
            if self.header_name in duplicates:
                return None
            matches = 0
            for key, value in headers.items():
                if key.lower() == self.header_name:
                    matches += 1
                    if matches > 1:
                        return None
                    assertion = value.strip()
        if not assertion or len(assertion.encode("utf-8")) > self.max_assertion_bytes:
            return None

        expected_audiences = self._resolve_expected_audiences(request)
        if not expected_audiences:
            return None

        try:
            unverified_header = jwt_mod.get_unverified_header(assertion)
        except Exception as exc:
            logger.warning("IAP assertion verification failed (%s)", type(exc).__name__, exc_info=True)
            return None
        if not isinstance(unverified_header, Mapping):
            return None
        alg = unverified_header.get("alg")
        if not isinstance(alg, str) or alg not in self.algorithms:
            return None
        kid = unverified_header.get("kid")
        if not isinstance(kid, str) or not kid:
            return None
        return jwt_mod, assertion, alg, kid, expected_audiences

    def _decode_and_build_identity(
        self,
        jwt_mod: Any,
        assertion: str,
        signing_key: Any,
        alg: str,
        expected_audiences: tuple[str, ...],
    ) -> "CallerIdentity | None":
        try:
            claims = jwt_mod.decode(
                assertion,
                signing_key,
                algorithms=[alg],
                audience=list(expected_audiences),
                issuer=self.issuer,
                options=self._decode_options,
            )
        except Exception as exc:
            logger.warning("IAP assertion verification failed (%s)", type(exc).__name__, exc_info=True)
            return None

        if not isinstance(claims, Mapping):
            return None

        if self.max_lifetime_seconds is not None:
            iat = claims.get("iat")
            exp = claims.get("exp")
            if not _is_finite_numeric(iat) or not _is_finite_numeric(exp):
                return None
            lifetime = float(exp) - float(iat)
            if lifetime < 0 or lifetime > self.max_lifetime_seconds:
                return None

        user_id = _optional_nonempty_str(claims.get("sub"))
        email_str = _optional_nonempty_str(claims.get("email"))
        if self.subject_required and user_id is None:
            return None

        raw_google = claims.get("google")
        google_claim = raw_google if isinstance(raw_google, Mapping) else None
        raw_gcip = claims.get("gcip")
        gcip_claim = raw_gcip if isinstance(raw_gcip, Mapping) else None
        raw_firebase = gcip_claim.get("firebase") if gcip_claim is not None else None
        firebase_claim = raw_firebase if isinstance(raw_firebase, Mapping) else None

        identity_source = (
            _optional_nonempty_str(claims.get("identity_source"))
            or _optional_nonempty_str(google_claim.get("identity_source") if google_claim else None)
            or _optional_nonempty_str(firebase_claim.get("sign_in_provider") if firebase_claim else None)
        )
        workforce_identity = _optional_nonempty_str(claims.get("workforce_identity")) or _optional_nonempty_str(
            google_claim.get("workforce_identity") if google_claim else None
        )
        iam_principal = _optional_nonempty_str(claims.get("iam_principal")) or _optional_nonempty_str(
            google_claim.get("iam_principal") if google_claim else None
        )
        hd = _optional_nonempty_str(claims.get("hd"))
        azp = _optional_nonempty_str(claims.get("azp"))
        additional_claims = FrozenDict({name: claims[name] for name in self.additional_claim_names if name in claims})

        return context_module.CallerIdentity(
            user_id=user_id,
            email=email_str,
            auth_scheme="iap",
            identity_source=identity_source,
            workforce_identity=workforce_identity,
            iam_principal=iam_principal,
            hd=hd,
            azp=azp,
            additional_claims=additional_claims,
        )

    def _resolve_expected_audiences(self, request: IdentityRequest) -> tuple[str, ...] | None:
        if callable(self.audience):
            try:
                resolved = self.audience(request)
                return validate_strict_audiences(resolved, label="IAP audience")
            except Exception:
                logger.debug("IAP audience resolver failed", exc_info=True)
                return None
        if isinstance(self.audience, str):
            return (self.audience,)
        return self.audience

    def _check_jwk_cache(self, kid: str) -> tuple[bool, Any | None, float]:
        """Inspect the JWK cache under lock and reserve a refresh slot on miss or expiry."""
        with self._lock:
            now = time.monotonic()
            is_fresh = bool(self._cached_jwks) and (now - self._cached_at) < self.key_cache_seconds
            cached = self._cached_jwks.get(kid)
            if is_fresh and (cached is not None or not self._can_refresh(now)):
                return True, cached, now
            self._last_refresh_attempt = now
            fallback = cached if is_fresh else None
            return False, fallback, now

    def _resolve_jwk(self, kid: str) -> Any | None:
        """Return the signing key for kid, refetching outside ``self._lock`` when stale or missing."""
        if self.jwks is not None:
            return self._cached_jwks.get(kid)

        hit, key_or_fallback, now = self._check_jwk_cache(kid)
        if hit:
            return key_or_fallback
        try:
            fetched = self._fetch_jwks()
        except Exception as exc:
            logger.warning("Failed to fetch IAP JWK set from %s (%s)", self.key_url, type(exc).__name__, exc_info=True)
            return key_or_fallback
        indexed = self._index_jwks(fetched)
        with self._lock:
            self._cached_jwks = indexed
            self._cached_at = now
        return indexed.get(kid)

    async def _resolve_jwk_async(self, kid: str) -> Any | None:
        """Resolve a signing key asynchronously without holding ``self._lock`` across I/O."""
        if self.jwks is not None:
            return self._cached_jwks.get(kid)

        hit, key_or_fallback, now = self._check_jwk_cache(kid)
        if hit:
            return key_or_fallback
        try:
            fetched = await run_sync(self._fetch_jwks)
        except Exception as exc:
            logger.warning("Failed to fetch IAP JWK set from %s (%s)", self.key_url, type(exc).__name__, exc_info=True)
            return key_or_fallback
        indexed = self._index_jwks(fetched)
        with self._lock:
            self._cached_jwks = indexed
            self._cached_at = now
        return indexed.get(kid)

    def _can_refresh(self, now: float) -> bool:
        if self._last_refresh_attempt is None:
            return True
        return (now - self._last_refresh_attempt) >= self.min_refresh_interval_seconds

    def _fetch_jwks(self) -> dict[str, Any]:
        client = self._sync_client
        if client is None:
            policy: Literal["public", "private"] = "private" if self.allow_loopback_http else "public"
            created = SyncHttpClient(
                timeout_s=5.0,
                follow_redirects=False,
                trust_env=False,
                max_response_bytes=self.max_jwks_bytes,
                address_policy=policy,
            )
            with self._lock:
                if self._sync_client is None:
                    self._sync_client = created
                    client = created
                else:
                    client = self._sync_client
            if client is not created:
                created.close()
        try:
            resp = client.request("GET", self.key_url, headers={"Accept": "application/json"})
            resp.raise_for_status()
        except HttpClientError as exc:
            msg = f"Failed to fetch IAP JWK set: {exc}"
            raise RuntimeError(msg) from exc
        raw = resp.content
        if len(raw) > self.max_jwks_bytes:
            msg = f"IAP JWK response exceeded maximum size of {self.max_jwks_bytes} bytes"
            raise ValueError(msg)
        payload = decode_json(raw)
        if not isinstance(payload, Mapping):
            msg = "IAP JWK response must be a JSON object"
            raise ValueError(msg)
        return dict(payload)

    @staticmethod
    def _index_jwks(payload: Mapping[str, Any]) -> dict[str, Any]:
        keys = payload.get("keys")
        if not isinstance(keys, list) or not keys:
            return {}
        jwt_mod = ensure_module(
            "jwt",
            package="pyjwt",
            install_package="pyjwt[crypto]",
        )
        indexed: dict[str, Any] = {}
        for entry in keys:
            if isinstance(entry, Mapping):
                kid = entry.get("kid")
                if isinstance(kid, str) and kid:
                    try:
                        indexed[kid] = jwt_mod.PyJWK.from_dict(dict(entry)).key
                    except Exception:
                        logger.warning("Skipping invalid JWK entry for kid=%r", kid, exc_info=True)
        return indexed


def parse_spiffe_uri(uri: str | None) -> ParsedSpiffeId | None:
    """Parse and validate a ``spiffe://`` URI according to the SPIFFE ID specification."""
    if not isinstance(uri, str) or not uri.startswith(SPIFFE_URI_PREFIX) or not uri.isascii():
        return None
    rest = uri.removeprefix(SPIFFE_URI_PREFIX)
    if not rest or contains_control_or_whitespace(rest) or any(ch in rest for ch in ("?", "#", "\\", "@", ":")):
        return None
    trust_domain, sep, raw_path = rest.partition("/")
    if not _SPIFFE_TRUST_DOMAIN_RE.fullmatch(trust_domain):
        return None
    if not sep:
        return ParsedSpiffeId(trust_domain=trust_domain, path="", uri=uri)
    if not raw_path or raw_path.endswith("/"):
        return None
    segments = raw_path.split("/")
    for segment in segments:
        if not segment or segment in {".", ".."} or not _SPIFFE_SEGMENT_RE.fullmatch(segment):
            return None
    return ParsedSpiffeId(trust_domain=trust_domain, path=f"/{raw_path}", uri=uri)


def is_spiffe_uri(value: str | None) -> bool:
    """Return True when ``value`` is a syntactically valid ``spiffe://`` workload identity URI."""
    return parse_spiffe_uri(value) is not None


def is_agent_principal(value: str | None) -> bool:
    """Return True when ``value`` names a federated agent principal or valid SPIFFE URI."""
    if not isinstance(value, str) or not value or not value.isascii() or contains_control_or_whitespace(value):
        return False
    for prefix in AGENT_PRINCIPAL_PREFIXES:
        if value.startswith(prefix) and len(value) > len(prefix):
            return True
    return is_spiffe_uri(value)


def extract_principal_identifier(identity_or_claims: "CallerIdentity | Mapping[str, Any]") -> str | None:
    """Return the preferred principal identifier, reading ``iam_principal`` before ``sub``/``user_id``."""
    if isinstance(identity_or_claims, Mapping):
        iam_principal = _optional_nonempty_str(identity_or_claims.get("iam_principal"))
        if iam_principal is not None:
            return iam_principal
        return _optional_nonempty_str(identity_or_claims.get("sub"))
    iam_principal = _optional_nonempty_str(getattr(identity_or_claims, "iam_principal", None))
    if iam_principal is not None:
        return iam_principal
    return _optional_nonempty_str(getattr(identity_or_claims, "user_id", None))


def is_agent_caller(identity_or_claims: "CallerIdentity | Mapping[str, Any]") -> bool:
    """Return True when the caller identity or claims map represents an agent or SPIFFE principal."""
    return is_agent_principal(extract_principal_identifier(identity_or_claims))


def extract_bearer_token(
    headers: Mapping[str, Any] | Sequence[tuple[bytes, bytes]],
    *,
    header_name: str = "authorization",
) -> str | None:
    """Extract a Bearer token string from HTTP/ASGI headers, returning None if absent or non-Bearer."""
    target = header_name.lower()
    raw_value: str | None = None
    if isinstance(headers, context_module.LoweredHeaders):
        candidate = headers.get(target)
        raw_value = candidate if isinstance(candidate, str) else None
    elif isinstance(headers, Mapping):
        for key, value in headers.items():
            if str(key).lower() == target and isinstance(value, str):
                raw_value = value
                break
    else:
        for raw_key, raw_val in headers:
            if raw_key.decode("latin-1").lower() == target:
                raw_value = raw_val.decode("latin-1")
                break
    if not raw_value:
        return None
    parts = raw_value.strip().split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        return None
    return parts[1].strip()


def caller_identity_from_principal(
    principal: AuthenticatedPrincipal,
    *,
    tenant_claim: str = "tenant_id",
    roles_claim: str = "roles",
) -> "CallerIdentity":
    """Convert a verified ``AuthenticatedPrincipal`` into a ``CallerIdentity``."""
    claims = principal.claims
    user_id = principal.sub or None
    raw_email = claims.get("email")
    email = raw_email if isinstance(raw_email, str) and raw_email else None
    raw_tenant = claims.get(tenant_claim)
    tenant_id = raw_tenant.strip() if isinstance(raw_tenant, str) and raw_tenant.strip() else "default"
    raw_roles = claims.get(roles_claim)
    if isinstance(raw_roles, str):
        roles = tuple(role for role in raw_roles.split() if role)
    elif isinstance(raw_roles, (list, tuple)):
        roles = tuple(str(role) for role in raw_roles if str(role))
    else:
        roles = ()
    return context_module.CallerIdentity(
        user_id=user_id,
        email=email,
        tenant_id=tenant_id,
        roles=roles,
        scopes=principal.scopes,
        auth_scheme="jwt",
    )


class _VerifierIdentitySourceMixin:
    """Shared sync and async Bearer token verification flow for verifier-backed identity sources."""

    __slots__ = ()

    verifier: Any
    tenant_claim: str
    roles_claim: str
    _verification_label: ClassVar[str]

    def resolve(self, request: IdentityRequest) -> "CallerIdentity | None":
        """Synchronously verify an Authorization Bearer token and return a CallerIdentity or None."""
        token = extract_bearer_token(request.headers)
        if not token:
            return None
        try:
            principal = self.verifier.verify_token_sync(token)
        except Exception as exc:
            logger.warning(
                "%s bearer verification failed (%s)", self._verification_label, type(exc).__name__, exc_info=True
            )
            return None
        return caller_identity_from_principal(
            principal,
            tenant_claim=self.tenant_claim,
            roles_claim=self.roles_claim,
        )

    async def resolve_async(self, request: IdentityRequest) -> "CallerIdentity | None":
        """Asynchronously verify an Authorization Bearer token and return a CallerIdentity or None."""
        token = extract_bearer_token(request.headers)
        if not token:
            return None
        try:
            principal = await self.verifier.verify_token(token)
        except Exception as exc:
            logger.warning(
                "%s bearer verification failed (%s)", self._verification_label, type(exc).__name__, exc_info=True
            )
            return None
        return caller_identity_from_principal(
            principal,
            tenant_claim=self.tenant_claim,
            roles_claim=self.roles_claim,
        )


class JwksIdentitySource(_VerifierIdentitySourceMixin):
    """Resolve ``CallerIdentity`` from inbound Bearer JWTs verified against a JWKS endpoint."""

    _verification_label: ClassVar[str] = "JWKS"

    def __init__(
        self,
        verifier: JWKSVerifier | None = None,
        *,
        config: JWKSConfig | None = None,
        async_client: Any = None,
        sync_client: Any = None,
        clock: Callable[[], float] | None = None,
        tenant_claim: str = "tenant_id",
        roles_claim: str = "roles",
    ) -> None:
        if verifier is None and config is None:
            msg = "JwksIdentitySource requires either verifier or config"
            raise ValueError(msg)
        if verifier is not None and config is not None:
            msg = "JwksIdentitySource accepts either verifier or config, not both"
            raise ValueError(msg)
        if verifier is not None:
            self.verifier = verifier
        else:
            if config is None:
                msg = "JwksIdentitySource requires either verifier or config"
                raise ValueError(msg)
            self.verifier = JWKSVerifier(
                config,
                async_client=async_client,
                sync_client=sync_client,
                clock=clock,
            )
        self.tenant_claim = tenant_claim
        self.roles_claim = roles_claim


class TokenInfoIdentitySource(_VerifierIdentitySourceMixin):
    """Resolve ``CallerIdentity`` from opaque OAuth 2.0 Bearer tokens via ``TokenInfoVerifier``."""

    _verification_label: ClassVar[str] = "TokenInfo"

    def __init__(
        self,
        verifier: "TokenInfoVerifier | None" = None,
        *,
        endpoint: str | None = _UNSET,
        audience: str | Sequence[str] | None = _UNSET,
        issuer: str | None = _UNSET,
        required_scopes: Sequence[str] = _UNSET,
        require_email_verified: bool = _UNSET,
        use_bearer_header: bool = _UNSET,
        ttl_seconds: float = _UNSET,
        max_cache_entries: int = _UNSET,
        allow_insecure_localhost: bool = _UNSET,
        client: "AsyncHttpRequester | None" = _UNSET,
        sync_client: "SyncHttpRequester | None" = _UNSET,
        dns_resolver: Callable[[str], Sequence[str]] | None = _UNSET,
        clock: Callable[[], float] = _UNSET,
        tenant_claim: str = "tenant_id",
        roles_claim: str = "roles",
    ) -> None:
        verifier_args: tuple[Any, ...] = (
            endpoint,
            audience,
            issuer,
            required_scopes,
            require_email_verified,
            use_bearer_header,
            ttl_seconds,
            max_cache_entries,
            allow_insecure_localhost,
            client,
            sync_client,
            dns_resolver,
            clock,
        )
        self.verifier: TokenInfoVerifier
        if verifier is not None:
            if any(value is not _UNSET for value in verifier_args):
                msg = "TokenInfoIdentitySource accepts either verifier or verifier options, not both"
                raise ValueError(msg)
            self.verifier = verifier
        else:
            verifiers_mod = ensure_module(
                "vertebra.agent.mcp.oauth_proxy.verifiers",
                package="vertebra-server",
            )
            resolved_endpoint = None if endpoint is _UNSET else endpoint
            self.verifier = verifiers_mod.TokenInfoVerifier(
                endpoint=verifiers_mod.DEFAULT_GOOGLE_TOKENINFO_ENDPOINT
                if resolved_endpoint is None
                else resolved_endpoint,
                audience=None if audience is _UNSET else audience,
                issuer=None if issuer is _UNSET else issuer,
                required_scopes=() if required_scopes is _UNSET else required_scopes,
                require_email_verified=False if require_email_verified is _UNSET else require_email_verified,
                use_bearer_header=False if use_bearer_header is _UNSET else use_bearer_header,
                ttl_seconds=60.0 if ttl_seconds is _UNSET else ttl_seconds,
                max_cache_entries=1024 if max_cache_entries is _UNSET else max_cache_entries,
                allow_insecure_localhost=False if allow_insecure_localhost is _UNSET else allow_insecure_localhost,
                client=None if client is _UNSET else client,
                sync_client=None if sync_client is _UNSET else sync_client,
                dns_resolver=None if dns_resolver is _UNSET else dns_resolver,
                clock=time.time if clock is _UNSET else clock,
            )
        self.tenant_claim = tenant_claim
        self.roles_claim = roles_claim


class CompositeIdentitySource:
    """Chain multiple identity sources in order, returning the first authenticated caller."""

    def __init__(self, sources: Sequence[IdentitySource]) -> None:
        copied = tuple(sources)
        if not copied:
            msg = "CompositeIdentitySource requires at least one identity source"
            raise ValueError(msg)
        self._sources = copied

    @property
    def sources(self) -> tuple[IdentitySource, ...]:
        """Return the ordered tuple of configured identity sources."""
        return self._sources

    def resolve(self, request: IdentityRequest) -> "CallerIdentity | None":
        """Resolve identity synchronously across configured sources in order, short-circuiting on authentication."""
        for source in self._sources:
            identity = source.resolve(request)
            if identity is not None and identity.is_authenticated:
                return identity
        return None

    async def resolve_async(self, request: IdentityRequest) -> "CallerIdentity | None":
        """Resolve identity asynchronously across configured sources in order, short-circuiting on authentication."""
        for source in self._sources:
            if isinstance(source, AsyncIdentitySource):
                identity = await source.resolve_async(request)
            else:
                identity = await run_sync(source.resolve, request)
            if identity is not None and identity.is_authenticated:
                return identity
        return None


async def resolve_caller_identity(
    source: IdentitySource | None,
    headers: Mapping[str, str],
    peer: str | None,
    *,
    raw_path: str | None = None,
) -> "CallerIdentity | None":
    """Resolve the caller through ``resolve_async`` or a worker thread.

    Args:
        source: Application identity source, or ``None`` for anonymous calls.
        headers: Call headers or metadata.
        peer: Client IP address, when known.
        raw_path: Raw ASCII request target path without consulting Host or forwarded headers.

    Returns:
        The resolved identity, or ``None``.
    """
    if source is None:
        return None
    request = IdentityRequest(headers=headers, peer=peer, raw_path=raw_path)
    if isinstance(source, AsyncIdentitySource):
        return await source.resolve_async(request)
    return await run_sync(source.resolve, request)


def _validate_iap_audience(value: Any) -> str:
    """Validate an IAP audience string as either ``/projects/<digits>/...`` or an HTTPS URL."""
    if not isinstance(value, str):
        msg = f"Invalid IAP audience {value!r}; expected '/projects/<number>/...' or 'https://...'"
        raise ValueError(msg)
    normalized = value.strip()
    if not normalized or contains_control_or_whitespace(normalized):
        msg = f"Invalid IAP audience {value!r}; expected '/projects/<number>/...' or 'https://...'"
        raise ValueError(msg)
    if normalized.startswith("/projects/"):
        parts = [segment for segment in normalized.split("/") if segment]
        if len(parts) >= 4 and parts[1].isdigit() and "?" not in normalized and "#" not in normalized:
            return normalized
        msg = f"Invalid IAP audience {value!r}; expected '/projects/<number>/...' or 'https://...'"
        raise ValueError(msg)
    if normalized.startswith("https://"):
        try:
            return validate_https_url(normalized, label="IAP audience")
        except ValueError as exc:
            msg = f"Invalid IAP audience {value!r}: {exc}"
            raise ValueError(msg) from exc
    msg = f"Invalid IAP audience {value!r}; expected '/projects/<number>/...' or 'https://...'"
    raise ValueError(msg)


def _optional_nonempty_str(value: Any) -> str | None:
    if isinstance(value, str) and value:
        return value
    return None


def _is_finite_numeric(value: Any) -> TypeGuard[int | float]:
    return type(value) is int or (isinstance(value, float) and math.isfinite(value))
