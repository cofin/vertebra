"""Authentication, RBAC/ABAC guards, CSRF, rate-limiting, and JWKS verification primitives."""

from __future__ import annotations

import hmac
import math
import secrets
import threading
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Iterable, Mapping, MutableMapping, Sequence
from typing import TYPE_CHECKING, Annotated, Any, TypeGuard

import anyio
import msgspec

from vertebra._vertebra import AsyncHttpClient, HttpClientError, Request, SyncHttpClient
from vertebra._vertebra import JWTGuard as NativeJWTGuard
from vertebra._vertebra import RateLimiter as NativeRateLimiter
from vertebra.framework._exceptions import (
    NotAuthorizedException,
    PermissionDeniedException,
    ServiceUnavailableException,
    TooManyRequestsException,
)
from vertebra.framework._plugins import InitPlugin
from vertebra.framework.di import Dependency, Provider, TypeDependency
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json
from vertebra.utils.validation import (
    contains_control_or_whitespace,
    validate_https_url,
    validate_strict_audiences,
)

if TYPE_CHECKING:
    from vertebra.framework._config import AppConfig
    from vertebra.framework.di import DependencyKey
    from vertebra.utils.http_client import AsyncHttpRequester, SyncHttpRequester

__all__ = (
    "AuthenticatedPrincipal",
    "CsrfConfig",
    "CsrfMiddleware",
    "Guard",
    "IapConfig",
    "JWTAuthGuard",
    "JWKSConfig",
    "JWKSUnavailableError",
    "JWKSVerifier",
    "MCPSurfaceMiddleware",
    "NoCredentials",
    "OidcInvokerGuard",
    "PermissionDeniedError",
    "Principal",
    "RateLimitConfig",
    "RateLimitGuard",
    "RateLimiter",
    "RequestPathAudience",
    "SecurityConfig",
    "SecurityContext",
    "SecurityPlugin",
    "collect_guard_security_keys",
    "requires_capability",
    "requires_role",
    "requires_scope",
    "requires_tenant",
)

_DEFAULT_GOOGLE_OIDC_ISSUERS: tuple[str, ...] = ("https://accounts.google.com", "accounts.google.com")
_DEFAULT_GOOGLE_OIDC_JWKS_URL: str = "https://www.googleapis.com/oauth2/v3/certs"
_DEFAULT_MCP_HEALTH_PATHS: tuple[str, ...] = ("/healthz", "/readyz", "/livez")
_OAUTH_PROTECTED_RESOURCE_PREFIX: str = "/.well-known/oauth-protected-resource"

type _AsgiScope = MutableMapping[str, Any]
type _AsgiReceive = Callable[[], Awaitable[MutableMapping[str, Any]]]
type _AsgiSend = Callable[[MutableMapping[str, Any]], Awaitable[None]]
type _AsgiApp = Callable[[_AsgiScope, _AsgiReceive, _AsgiSend], Awaitable[None]]
type _NormalizedExcludePatterns = tuple[frozenset[str], tuple[str, ...]]


class JWKSUnavailableError(ServiceUnavailableException, RuntimeError):
    """Raised when a remote JWKS document cannot be fetched, translating to HTTP 503."""


class NoCredentials(Exception):
    """Raised by an authentication mechanism when it establishes no usable identity, allowing fallthrough."""


class PermissionDeniedError(PermissionDeniedException, PermissionError):
    """Raised when a security guard rejects a principal or request."""

    def __new__(cls, *args: Any, **kwargs: Any) -> PermissionDeniedError:
        """Construct the dual-inherited PermissionError while tolerating HTTPException keyword arguments."""
        first_msg = args[0] if args else kwargs.get("detail", "Forbidden")
        return PermissionError.__new__(cls, first_msg)


class Principal(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Authenticated subject identity with roles, scopes, capabilities, and tenant context."""

    subject: str
    email: str | None = None
    tenant_id: str | None = None
    roles: frozenset[str] = msgspec.field(default_factory=frozenset)
    scopes: frozenset[str] = msgspec.field(default_factory=frozenset)
    capabilities: frozenset[str] = msgspec.field(default_factory=frozenset)
    claims: dict[str, Any] = msgspec.field(default_factory=dict)

    def has_role(self, role: str) -> bool:
        """Return True if the principal holds role."""
        return role in self.roles

    def has_scope(self, scope: str) -> bool:
        """Return True if the principal holds scope."""
        return scope in self.scopes

    def has_capability(self, capability: str) -> bool:
        """Return True if the principal holds capability."""
        return capability in self.capabilities

    @classmethod
    def from_jwt(
        cls,
        authenticated: AuthenticatedPrincipal,
        *,
        tenant_claim: str = "tenant_id",
        roles_claim: str = "roles",
        capabilities_claim: str = "capabilities",
    ) -> Principal:
        """Construct a Principal from a verified JWT AuthenticatedPrincipal and its claims."""
        claims = authenticated.claims
        raw_email = claims.get("email")
        email = raw_email if isinstance(raw_email, str) and raw_email else None
        raw_tenant = claims.get(tenant_claim)
        tenant_id = raw_tenant.strip() if isinstance(raw_tenant, str) and raw_tenant.strip() else None
        roles = _parse_claim_set(claims.get(roles_claim))
        capabilities = _parse_claim_set(claims.get(capabilities_claim))
        return cls(
            subject=authenticated.sub,
            email=email,
            tenant_id=tenant_id,
            roles=roles,
            scopes=frozenset(authenticated.scopes),
            capabilities=capabilities,
            claims=dict(claims),
        )


class AuthenticatedPrincipal(msgspec.Struct, frozen=True, gc=False):
    """Verified JWT principal decoded from HMAC or asymmetric JWKS tokens."""

    sub: str
    scopes: tuple[str, ...] = ()
    claims: dict[str, Any] = msgspec.field(default_factory=dict)

    @property
    def is_authenticated(self) -> bool:
        """Return True for authenticated principals."""
        return True

    @property
    def display_name(self) -> str:
        """Return the principal subject identifier."""
        return self.sub


class Guard:
    """Security guard evaluating a SecurityContext."""

    __slots__ = ("__name__", "_any_role", "_capabilities", "_roles", "_scopes", "_tenants")

    def __init__(
        self,
        *,
        roles: Iterable[str] = (),
        scopes: Iterable[str] = (),
        capabilities: Iterable[str] = (),
        tenants: Iterable[str] = (),
        any_role: bool = False,
        name: str | None = None,
    ) -> None:
        """Initialize guard with required identity attributes."""
        self._roles = frozenset(roles)
        self._scopes = frozenset(scopes)
        self._capabilities = frozenset(capabilities)
        self._tenants = frozenset(tenants)
        self._any_role = any_role
        self.__name__ = name or "Guard.requires"

    def __call__(self, ctx: SecurityContext) -> bool:
        """Evaluate the security context against this guard's rules."""
        if ctx.principal is None:
            return False
        if self._roles:
            if self._any_role:
                if not (ctx.principal.roles & self._roles):
                    return False
            elif not self._roles.issubset(ctx.principal.roles):
                return False
        if self._scopes and not self._scopes.issubset(ctx.principal.scopes):
            return False
        if self._capabilities and not self._capabilities.issubset(ctx.principal.capabilities):
            return False
        return not (self._tenants and (ctx.principal.tenant_id is None or ctx.principal.tenant_id not in self._tenants))

    @classmethod
    def requires(
        cls,
        *,
        roles: Iterable[str] = (),
        scopes: Iterable[str] = (),
        capabilities: Iterable[str] = (),
        tenants: Iterable[str] = (),
        any_role: bool = False,
    ) -> Guard:
        """Construct a compiled guard with required roles, scopes, capabilities, or tenants."""
        return cls(
            roles=roles,
            scopes=scopes,
            capabilities=capabilities,
            tenants=tenants,
            any_role=any_role,
        )


class SecurityContext(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Request-scoped security context evaluated by route guards."""

    principal: Principal | None = None
    client_ip: str = "127.0.0.1"
    headers: dict[str, str] = msgspec.field(default_factory=dict)

    @property
    def is_authenticated(self) -> bool:
        """Return True when a verified Principal is present."""
        return self.principal is not None

    def enforce(self, *guards: Callable[[SecurityContext], bool] | Guard) -> Principal:
        """Evaluate all guards and return the authenticated Principal or raise PermissionDeniedError."""
        if self.principal is None:
            msg = "Authentication required"
            raise PermissionDeniedError(msg)
        for guard in guards:
            if not guard(self):
                guard_name = getattr(guard, "__name__", repr(guard))
                msg = f"Security guard {guard_name} rejected principal {self.principal.subject!r}"
                raise PermissionDeniedError(msg)
        return self.principal


class CsrfConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Cross-Site Request Forgery protection configuration.

    ``secret`` keys the HMAC-SHA256 signature carried by every token, so only
    tokens issued by ``CsrfMiddleware.generate_token`` pass verification.
    """

    secret: str
    cookie_name: str = "vtb_csrf"
    header_name: str = "x-csrf-token"
    safe_methods: frozenset[str] = frozenset({"GET", "HEAD", "OPTIONS", "TRACE"})
    exclude_paths: tuple[str, ...] = ()


class RateLimitConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Token-bucket rate limit configuration.

    The client key is one hop of the comma-separated ``key_header`` value,
    counted from the right: ``trusted_proxy_hops=1`` selects the last entry,
    which is the address the nearest proxy recorded, and each further trusted
    proxy in front of the application adds one. Entries to the left of that
    hop are supplied by the client and never used.

    The native ``Request`` carries no peer address, so there is no per-client
    fallback. Requests share a single bucket when ``key_header`` is ``None``,
    when the header is absent, or when it holds fewer than
    ``trusted_proxy_hops`` entries.

    ``max_keys`` bounds the number of tracked client keys. Once it is reached,
    requests from keys that are not yet tracked draw from one shared overflow
    bucket until idle keys are dropped.
    """

    requests_per_window: int = 100
    window_seconds: int = 60
    key_header: str | None = "x-forwarded-for"
    trusted_proxy_hops: int = 1
    max_keys: int = 65536
    exclude_paths: tuple[str, ...] = ()


class RequestPathAudience:
    """Derive exact expected JWT audiences by joining strict HTTPS origins to a request's raw path.

    Never reads ``Host`` or ``X-Forwarded-*`` headers. Rejects non-ASCII paths, fragments,
    control characters, whitespace, and relative paths.
    """

    __slots__ = ("_origins",)

    def __init__(self, origins: str | Sequence[str]) -> None:
        """Initialize with one or more strict ``https://host[:port]`` origins."""
        raw = (origins,) if isinstance(origins, str) else origins
        if isinstance(raw, (bytes, bytearray)) or not isinstance(raw, Sequence) or not raw:
            msg = "RequestPathAudience requires at least one strict HTTPS origin"
            raise ValueError(msg)
        self._origins: tuple[str, ...] = tuple(
            dict.fromkeys(
                validate_https_url(item, origin_only=True, label="RequestPathAudience origin") for item in raw
            )
        )

    @property
    def origins(self) -> tuple[str, ...]:
        """Return the configured immutable tuple of strict HTTPS origins."""
        return self._origins

    def resolve(self, raw_path: str | bytes | None) -> tuple[str, ...]:
        """Join configured origins to ``raw_path`` after stripping any ``?query`` suffix."""
        if isinstance(raw_path, bytes):
            try:
                path_str = raw_path.decode("ascii")
            except UnicodeDecodeError as exc:
                msg = "raw_path must be valid ASCII"
                raise ValueError(msg) from exc
        elif isinstance(raw_path, str):
            path_str = raw_path
        else:
            msg = "raw_path is required to compute request-path audiences"
            raise ValueError(msg)

        if not path_str or not path_str.isascii() or "#" in path_str or contains_control_or_whitespace(path_str):
            msg = "raw_path must be ASCII without fragments, whitespace, or control characters"
            raise ValueError(msg)
        path_only = path_str.split("?", 1)[0]
        if not path_only.startswith("/"):
            msg = "raw_path must begin with '/'"
            raise ValueError(msg)
        return tuple(f"{origin}{path_only}" for origin in self._origins)

    def __call__(self, request_or_path: Any) -> tuple[str, ...]:
        """Resolve expected audiences from a raw path string/bytes or request carrying ``raw_path``."""
        if isinstance(request_or_path, (str, bytes)):
            return self.resolve(request_or_path)
        return self.resolve(getattr(request_or_path, "raw_path", None))


class IapConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Configuration for a reverse-proxy or Identity-Aware Proxy JWT assertion mechanism."""

    audience: str | tuple[str, ...] | RequestPathAudience | Callable[[Any], str | Sequence[str]]
    """Expected audience string, tuple of audiences, ``RequestPathAudience``, or callable resolver."""
    name: str = "iap"
    """Unique logical name identifying this assertion mechanism."""
    header_name: str = "x-goog-iap-jwt-assertion"
    """Lowercased HTTP header name carrying the signed JWT assertion."""
    issuer: str = "https://cloud.google.com/iap"
    """Expected strict HTTPS JWT issuer claim."""
    key_url: str = "https://www.gstatic.com/iap/verify/public_key-jwk"
    """HTTPS URL serving the JWK set for assertion verification."""
    key_cache_seconds: float = 3600.0
    """Cache lifetime in seconds for fetched JWK documents."""
    min_refresh_interval_seconds: float = 5.0
    """Minimum interval in seconds between unknown-key refresh requests."""
    max_assertion_bytes: int = 16_384
    """Maximum permitted UTF-8 byte length of an inbound JWT assertion."""
    max_jwks_bytes: int = 1_048_576
    """Maximum permitted byte size of a fetched JWK document."""
    max_lifetime_seconds: int | None = 600
    """Maximum permitted ``exp - iat`` token lifetime in seconds, or ``None`` to disable."""
    subject_required: bool = True
    """When True, require a non-empty ``sub`` claim; when False, allow missing subject for fallthrough."""
    additional_claim_names: tuple[str, ...] = ()
    """Additional top-level claim names copied into the resolved identity."""
    algorithms: tuple[str, ...] = ("ES256",)
    """Allowed asymmetric JWS signing algorithms."""
    jwks: Mapping[str, Any] | None = None
    """Optional static JWK set dictionary used instead of remote HTTP fetching."""
    allow_loopback_http: bool = False
    """Permit ``http://`` loopback URLs for local testing of ``issuer`` and ``key_url``."""

    def __post_init__(self) -> None:
        """Validate mechanism name, header token, issuer URL, and JWK endpoint URL."""
        if not self.name or not self.name.strip():
            msg = "IapConfig.name must be a non-empty string"
            raise ValueError(msg)
        if not self.header_name or not self.header_name.isascii() or contains_control_or_whitespace(self.header_name):
            msg = "IapConfig.header_name must be a non-empty ASCII token without whitespace or control characters"
            raise ValueError(msg)
        msgspec.structs.force_setattr(self, "header_name", self.header_name.lower())
        validate_https_url(self.issuer, allow_loopback_http=self.allow_loopback_http, label="IapConfig.issuer")
        validate_https_url(self.key_url, allow_loopback_http=self.allow_loopback_http, label="IapConfig.key_url")


class SecurityConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Aggregate security configuration for Vertebra and Litestar applications."""

    jwt_issuer: str | None = None
    """Default expected issuer applied to JWT guards when they declare none."""
    jwt_audience: str | None = None
    """Default expected audience applied to JWT guards and legacy ``enable_iap``."""
    enable_iap: bool = False
    """Enable default single IAP mechanism using ``jwt_audience``."""
    iap: IapConfig | Sequence[IapConfig] | None = None
    """Optional single ``IapConfig`` or sequence of ``IapConfig`` with distinct names and headers."""
    csrf: CsrfConfig | None = None
    """Optional signed double-submit CSRF protection configuration."""
    rate_limit: RateLimitConfig | None = None
    """Optional token-bucket rate limiting configuration."""
    exclude_paths: tuple[str, ...] = ("/health", "/healthz", "/readyz")
    """Paths excluded from automatic security enforcement."""

    def __post_init__(self) -> None:
        """Validate that multiple IAP mechanisms declare distinct names and header names."""
        if self.iap is None:
            return
        configs = (self.iap,) if isinstance(self.iap, IapConfig) else tuple(self.iap)
        if not configs:
            msg = "SecurityConfig.iap sequence must contain at least one IapConfig"
            raise ValueError(msg)
        seen_names: set[str] = set()
        seen_headers: set[str] = set()
        for entry in configs:
            if not isinstance(entry, IapConfig):
                msg = f"SecurityConfig.iap entries must be IapConfig instances, got {type(entry).__name__}"
                raise TypeError(msg)
            if entry.name in seen_names:
                msg = f"Duplicate IapConfig.name: {entry.name!r}"
                raise ValueError(msg)
            if entry.header_name in seen_headers:
                msg = f"Duplicate IapConfig.header_name: {entry.header_name!r}"
                raise ValueError(msg)
            seen_names.add(entry.name)
            seen_headers.add(entry.header_name)


class JWKSConfig(msgspec.Struct, frozen=True, gc=False):
    """Configuration for asymmetric JWT verification against a remote JWKS endpoint.

    With ``audience`` unset, a token that carries an ``aud`` claim is rejected unless the caller
    passes the expected audience to the verify call.
    """

    jwks_url: str
    """Remote HTTPS JWKS endpoint URL."""
    issuer: str | None = None
    """Optional expected ``iss`` claim value."""
    audience: str | tuple[str, ...] | None = None
    """Optional expected ``aud`` claim value or tuple of allowed values."""
    algorithms: tuple[str, ...] = (
        "ES384",
        "ES512",
        "RS384",
        "RS512",
        "PS384",
        "PS512",
        "RS256",
        "ES256",
        "EdDSA",
    )
    """Allowed asymmetric JWS signing algorithms."""
    cache_ttl_seconds: float = 300.0
    """Cache lifetime in seconds for a fetched JWKS document."""
    min_refresh_interval_seconds: float = 5.0
    """Minimum interval in seconds between unknown-kid refresh attempts."""
    request_timeout_seconds: float = 5.0
    """HTTP timeout in seconds when fetching the JWKS endpoint."""
    leeway_seconds: float = 0.0
    """Clock skew tolerance in seconds applied during ``exp`` and ``nbf`` checks."""
    allow_loopback_http: bool = False
    """Permit plain ``http://`` loopback URLs (``127.0.0.1``, ``::1``, ``localhost``) for local testing."""
    max_jwks_bytes: int = 1_048_576
    """Maximum permitted JWKS response payload size in bytes (default 1 MiB)."""
    max_token_bytes: int = 16_384
    """Maximum permitted UTF-8 byte length of an inbound JWT string (default 16 KiB)."""
    max_lifetime_seconds: int | None = None
    """Optional upper bound on ``exp - iat`` in seconds; requires ``iat`` when set."""
    subject_required: bool = True
    """When True, reject tokens lacking a non-empty string ``sub`` claim."""


class CsrfMiddleware:
    """Issues and validates signed double-submit CSRF tokens on unsafe HTTP methods.

    A token is ``<nonce>.<signature>``, where the signature is the hex
    HMAC-SHA256 of the nonce under ``CsrfConfig.secret``. A request passes when
    its header and cookie carry the same token and that token's signature is
    valid, so a matching pair that this middleware did not issue is refused.
    """

    __slots__ = ("_config", "_key")

    def __init__(self, config: CsrfConfig) -> None:
        """Initialize middleware with CSRF configuration, rejecting an empty signing secret."""
        if not config.secret:
            msg = "CsrfConfig.secret must be a non-empty string"
            raise ValueError(msg)
        self._config = config
        self._key = config.secret.encode("utf-8")

    @property
    def config(self) -> CsrfConfig:
        """Return the CSRF configuration."""
        return self._config

    def generate_token(self, *, binding: str | None = None) -> str:
        """Generate a signed URL-safe CSRF token of the form ``<nonce>.<signature>``."""
        nonce = secrets.token_urlsafe(32)
        return f"{nonce}.{self._sign(nonce, binding=binding)}"

    def verify_tokens(
        self,
        header_token: str | None,
        cookie_token: str | None,
        *,
        binding: str | None = None,
    ) -> bool:
        """Return True when both tokens are present, equal, and carry a valid signature.

        Values are compared as bytes in constant time, so tokens holding
        characters outside ASCII are refused instead of raising.
        """
        if not header_token or not cookie_token:
            return False
        header_bytes = header_token.encode("utf-8", "surrogatepass")
        if not hmac.compare_digest(header_bytes, cookie_token.encode("utf-8", "surrogatepass")):
            return False
        nonce, separator, signature = header_token.rpartition(".")
        if not separator or not nonce:
            return False
        expected = self._sign(nonce, binding=binding).encode("ascii")
        return hmac.compare_digest(signature.encode("utf-8", "surrogatepass"), expected)

    def verify_request(
        self,
        method: str,
        headers: Mapping[str, str],
        cookies: Mapping[str, str],
        *,
        binding: str | None = None,
    ) -> bool:
        """Verify request CSRF tokens, allowing safe methods and requiring a signed header/cookie pair otherwise."""
        if method.upper() in self._config.safe_methods:
            return True
        header_name = self._config.header_name
        header_lower = header_name.lower()
        header_token = headers.get(header_name)
        if header_token is None:
            header_token = headers.get(header_lower)
        if header_token is None:
            for key, value in headers.items():
                if key.lower() == header_lower:
                    header_token = value
                    break
        return self.verify_tokens(header_token, cookies.get(self._config.cookie_name), binding=binding)

    def _sign(self, nonce: str, *, binding: str | None = None) -> str:
        message = nonce if binding is None else f"{nonce}\x00{binding}"
        return hmac.digest(self._key, message.encode("utf-8", "surrogatepass"), "sha256").hex()


class RateLimiter:
    """Token-bucket rate limiter tracking request quotas per client key.

    A bucket that has been idle for a full window has refilled to capacity, so
    idle buckets are dropped once per window without changing any decision.
    The number of tracked keys never exceeds ``RateLimitConfig.max_keys``: a
    request from an untracked key that arrives while the map is full draws from
    one shared overflow bucket instead of adding a key.
    """

    __slots__ = (
        "_buckets",
        "_capacity",
        "_config",
        "_lock",
        "_max_keys",
        "_next_sweep",
        "_overflow",
        "_refill_rate",
        "_window",
    )

    def __init__(self, config: RateLimitConfig) -> None:
        """Initialize rate limiter with configuration, rejecting limits below one."""
        for field_name in ("requests_per_window", "window_seconds", "trusted_proxy_hops", "max_keys"):
            if getattr(config, field_name) < 1:
                msg = f"RateLimitConfig.{field_name} must be at least 1"
                raise ValueError(msg)
        self._config = config
        self._capacity = float(config.requests_per_window)
        self._window = float(config.window_seconds)
        self._refill_rate = self._capacity / self._window
        self._max_keys = config.max_keys
        self._buckets: dict[str, tuple[float, float]] = {}
        self._overflow: tuple[float, float] | None = None
        self._next_sweep = -math.inf
        self._lock = threading.Lock()

    @property
    def config(self) -> RateLimitConfig:
        """Return the rate limit configuration."""
        return self._config

    def allow(self, key: str, *, now: float | None = None) -> bool:
        """Check whether a request for client key is allowed under current rate limits."""
        current_time = time.monotonic() if now is None else now

        with self._lock:
            buckets = self._buckets
            if current_time >= self._next_sweep:
                idle_since = current_time - self._window
                for idle_key in [name for name, (_, last_time) in buckets.items() if last_time <= idle_since]:
                    del buckets[idle_key]
                self._next_sweep = current_time + self._window

            bucket = buckets.get(key)
            if bucket is None and len(buckets) >= self._max_keys:
                allowed, self._overflow = self._take(self._overflow, current_time)
                return allowed
            allowed, buckets[key] = self._take(bucket, current_time)
            return allowed

    def reset(self) -> None:
        """Clear all active client rate limit buckets."""
        with self._lock:
            self._buckets.clear()
            self._overflow = None
            self._next_sweep = -math.inf

    def _take(self, bucket: tuple[float, float] | None, current_time: float) -> tuple[bool, tuple[float, float]]:
        """Refill a bucket to ``current_time`` and take one token, returning the decision and the new bucket."""
        if bucket is None:
            return True, (self._capacity - 1.0, current_time)
        tokens, last_time = bucket
        tokens = min(self._capacity, tokens + max(0.0, current_time - last_time) * self._refill_rate)
        if tokens >= 1.0:
            return True, (tokens - 1.0, current_time)
        return False, (tokens, current_time)


class RateLimitGuard:
    """Framework-neutral token-bucket rate limit guard backed by Rust ``RateLimiter``."""

    __slots__ = ("_capacity", "_limiter", "_lock", "_max_keys", "_refill_rate", "_state")

    def __init__(
        self,
        capacity: int = 100,
        refill_rate: float = 10.0,
        *,
        refill_rate_per_sec: float | None = None,
        max_keys: int = 65536,
    ) -> None:
        """Initialize the Rust-backed rate limit guard with capacity, refill rate, and bounded tracking."""
        if max_keys < 1:
            msg = "RateLimitGuard.max_keys must be at least 1"
            raise ValueError(msg)
        self._capacity = max(1, int(capacity))
        resolved_rate = refill_rate if refill_rate_per_sec is None else refill_rate_per_sec
        self._refill_rate = max(0.0, float(resolved_rate))
        self._max_keys = int(max_keys)
        self._limiter = NativeRateLimiter(self._capacity, self._refill_rate)
        self._lock = threading.Lock()
        self._state: OrderedDict[str, tuple[float, float]] = OrderedDict()

    @property
    def capacity(self) -> int:
        """Return the burst token bucket capacity."""
        return self._capacity

    @property
    def refill_rate(self) -> float:
        """Return the refill rate in tokens per second."""
        return self._refill_rate

    @property
    def refill_rate_per_sec(self) -> float:
        """Return the refill rate in tokens per second."""
        return self._refill_rate

    @property
    def max_keys(self) -> int:
        """Return the maximum number of tracked client keys retained in local estimation state."""
        return self._max_keys

    def allow(self, key: str = "default", tokens: int = 1) -> bool:
        """Return True if ``key`` has at least ``tokens`` available and consume them."""
        requested = max(1, int(tokens))
        allowed = bool(self._limiter.acquire(key, requested))
        now = time.monotonic()
        with self._lock:
            current = self._current_tokens_locked(key, now)
            if allowed:
                updated = max(0.0, current - float(requested))
            else:
                updated = min(current, float(requested) - 1e-6) if current >= float(requested) else current
            if key not in self._state and len(self._state) >= self._max_keys:
                self._evict_locked(now)
            self._state[key] = (max(0.0, updated), now)
            self._state.move_to_end(key)
        return allowed

    def remaining(self, key: str = "default") -> int:
        """Return the estimated integer number of tokens currently available for ``key``."""
        now = time.monotonic()
        with self._lock:
            return int(self._current_tokens_locked(key, now))

    def reset_after(self, key: str = "default", tokens: int = 1) -> float:
        """Return seconds until ``tokens`` are available for ``key``, or ``inf`` when refill is disabled."""
        requested = float(max(1, int(tokens)))
        now = time.monotonic()
        with self._lock:
            current = self._current_tokens_locked(key, now)
        deficit = requested - current
        if deficit <= 0.0:
            return 0.0
        if self._refill_rate <= 0.0:
            return float("inf")
        return deficit / self._refill_rate

    def _current_tokens_locked(self, key: str, now: float) -> float:
        entry = self._state.get(key)
        if entry is None:
            return float(self._capacity)
        stored_tokens, last_ts = entry
        elapsed = max(0.0, now - last_ts)
        return min(float(self._capacity), stored_tokens + elapsed * self._refill_rate)

    def _evict_locked(self, now: float) -> None:
        if self._refill_rate > 0.0:
            cap = float(self._capacity)
            idle = [
                k for k, (stored, ts) in self._state.items() if stored + max(0.0, now - ts) * self._refill_rate >= cap
            ]
            for k in idle:
                del self._state[k]
        while len(self._state) >= self._max_keys:
            self._state.popitem(last=False)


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
        self._guard = NativeJWTGuard(secret_bytes, int(leeway_secs))
        self._issuer = issuer
        self._audience = audience
        self._scheme = scheme.lower()

    @property
    def issuer(self) -> str | None:
        """Return the issuer every token must carry, or None when the issuer is not checked."""
        return self._issuer

    @property
    def audience(self) -> str | tuple[str, ...] | None:
        """Return the accepted audience or audiences, or None when tokens must not carry an audience."""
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
        if not isinstance(token, str) or not token.strip():
            msg = "JWT token must be a non-empty string"
            raise ValueError(msg)
        payload_json = self._guard.validate(token.strip())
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
        """Return the verifier configuration."""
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
        if not isinstance(token, str) or not token.strip():
            msg = "JWT token must be a non-empty string"
            raise ValueError(msg)
        alg, kid = self._parse_unverified_header(token)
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


class OidcInvokerGuard:
    """OIDC push-delivery route guard built on ``JWKSVerifier``.

    Verifies ``Authorization: Bearer`` tokens against configured audience(s), issuer(s),
    an exact non-empty set of allowed email addresses, and ``email_verified is True``.
    Raises HTTP 401 for missing or invalid tokens, HTTP 403 for unverified or disallowed
    emails, and HTTP 503 when JWKS retrieval fails.
    """

    __slots__ = ("__name__", "_audiences", "_emails", "_issuers", "_owns_verifier", "_verifier")

    def __init__(
        self,
        *,
        audience: str | Sequence[str],
        emails: Iterable[str],
        issuers: Sequence[str] = _DEFAULT_GOOGLE_OIDC_ISSUERS,
        jwks_url: str = _DEFAULT_GOOGLE_OIDC_JWKS_URL,
        verifier: JWKSVerifier | None = None,
        async_client: AsyncHttpRequester | None = None,
        allow_loopback_http: bool = False,
        leeway_seconds: float = 0.0,
        cache_ttl_seconds: float = 300.0,
        request_timeout_seconds: float = 5.0,
        max_lifetime_seconds: int | None = None,
        name: str | None = None,
    ) -> None:
        """Initialize the OIDC invoker guard with validated audiences, allowed emails, and issuers."""
        self._audiences = validate_strict_audiences(audience, label="OidcInvokerGuard.audience")
        normalized_emails = frozenset(emails)
        if not normalized_emails or any(
            not isinstance(item, str) or not item or contains_control_or_whitespace(item) for item in normalized_emails
        ):
            msg = "OidcInvokerGuard.emails must be a non-empty set of valid email strings"
            raise ValueError(msg)
        normalized_issuers = tuple(dict.fromkeys(issuers))
        if not normalized_issuers or any(
            not isinstance(item, str) or not item or contains_control_or_whitespace(item) for item in normalized_issuers
        ):
            msg = "OidcInvokerGuard.issuers must contain at least one non-empty issuer string"
            raise ValueError(msg)
        self._emails = normalized_emails
        self._issuers = frozenset(normalized_issuers)
        if verifier is not None:
            self._verifier = verifier
            self._owns_verifier = False
        else:
            self._verifier = JWKSVerifier(
                JWKSConfig(
                    jwks_url=jwks_url,
                    audience=self._audiences,
                    cache_ttl_seconds=cache_ttl_seconds,
                    request_timeout_seconds=request_timeout_seconds,
                    leeway_seconds=leeway_seconds,
                    allow_loopback_http=allow_loopback_http,
                    max_lifetime_seconds=max_lifetime_seconds,
                ),
                async_client=async_client,
            )
            self._owns_verifier = True
        self.__name__ = name or "OidcInvokerGuard"

    @property
    def audiences(self) -> tuple[str, ...]:
        """Return accepted JWT audience values."""
        return self._audiences

    @property
    def emails(self) -> frozenset[str]:
        """Return exact allowed verified invoker email addresses."""
        return self._emails

    @property
    def issuers(self) -> frozenset[str]:
        """Return accepted OIDC issuer strings."""
        return self._issuers

    async def verify_header(self, header_value: str | None) -> Principal:
        """Verify an ``Authorization: Bearer`` header value and return the caller Principal."""
        try:
            authenticated = await self._verifier.verify_header(header_value, audience=self._audiences)
        except JWKSUnavailableError:
            raise
        except ValueError as exc:
            raise NotAuthorizedException(
                "Invalid authentication credentials",
                headers={"WWW-Authenticate": "Bearer"},
            ) from exc
        if authenticated is None:
            raise NotAuthorizedException(
                "Missing authentication credentials",
                headers={"WWW-Authenticate": "Bearer"},
            )
        claims = authenticated.claims
        issuer = claims.get("iss")
        if not isinstance(issuer, str) or issuer not in self._issuers:
            raise NotAuthorizedException(
                "Invalid authentication credentials",
                headers={"WWW-Authenticate": "Bearer"},
            )
        email = claims.get("email")
        if claims.get("email_verified") is not True or not isinstance(email, str) or email not in self._emails:
            raise PermissionDeniedError("Caller email is not permitted")
        return Principal.from_jwt(authenticated)

    async def verify_request(self, request: Request | Mapping[str, str]) -> Principal:
        """Verify the inbound request or header mapping and return the caller Principal."""
        if isinstance(request, Mapping):
            auth_header: str | None = None
            for key, value in request.items():
                if key.lower() == "authorization":
                    auth_header = value
                    break
        else:
            auth_values = request.headers.get_all("authorization")
            if len(auth_values) > 1:
                raise NotAuthorizedException(
                    "Invalid authentication credentials",
                    headers={"WWW-Authenticate": "Bearer"},
                )
            auth_header = auth_values[0] if auth_values else None
        return await self.verify_header(auth_header)

    async def __call__(self, request: Request) -> bool:
        """Enforce OIDC invoker authentication as a Vertebra route guard."""
        await self.verify_request(request)
        return True

    async def aclose(self) -> None:
        """Close the internally managed ``JWKSVerifier`` HTTP client if owned."""
        if self._owns_verifier:
            await self._verifier.aclose()


class MCPSurfaceMiddleware:
    """ASGI wrapper restricting reachable HTTP and WebSocket paths to an explicit allowlist.

    Unmatched HTTP requests receive ``404 Not Found`` and unmatched WebSocket upgrades
    are closed with code ``1008`` (policy violation). Lifespan scopes pass through unchanged.
    """

    __slots__ = ("_allowed_prefixes", "_app")

    def __init__(
        self,
        app: _AsgiApp,
        *,
        mcp_base_path: str = "/mcp",
        allowed_prefixes: Sequence[str] | None = None,
        include_oauth_metadata: bool = False,
    ) -> None:
        """Initialize the surface middleware around an ASGI application.

        Args:
            app: Downstream ASGI 3.0 callable.
            mcp_base_path: Base path for the MCP surface when ``allowed_prefixes`` is omitted.
            allowed_prefixes: Explicit sequence of allowed path prefixes. When ``None``, defaults
                to ``mcp_base_path``, ``/healthz``, ``/readyz``, ``/livez``, and optionally
                ``/.well-known/oauth-protected-resource``.
            include_oauth_metadata: Include ``/.well-known/oauth-protected-resource`` in the
                default prefix list when ``allowed_prefixes`` is omitted.
        """
        self._app = app
        if allowed_prefixes is not None:
            raw_prefixes = tuple(allowed_prefixes)
        else:
            defaults: list[str] = [mcp_base_path, *_DEFAULT_MCP_HEALTH_PATHS]
            if include_oauth_metadata:
                defaults.append(_OAUTH_PROTECTED_RESOURCE_PREFIX)
            raw_prefixes = tuple(defaults)
        self._allowed_prefixes: tuple[str, ...] = tuple(
            dict.fromkeys(_normalize_request_path(prefix).rstrip("/") or "/" for prefix in raw_prefixes if prefix)
        )

    @property
    def allowed_prefixes(self) -> tuple[str, ...]:
        """Return the normalized tuple of allowed path prefixes."""
        return self._allowed_prefixes

    def is_allowed(self, path: str) -> bool:
        """Return True when the normalized request path matches a configured prefix boundary."""
        if not path or not path.startswith("/"):
            return False
        normalized = _normalize_request_path(path).rstrip("/") or "/"
        for prefix in self._allowed_prefixes:
            if prefix == "/" or normalized == prefix or normalized.startswith(f"{prefix}/"):
                return True
        return False

    async def __call__(self, scope: _AsgiScope, receive: _AsgiReceive, send: _AsgiSend) -> None:
        """Forward allowed requests, reply 404 to disallowed HTTP paths, and close disallowed WebSockets with 1008."""
        scope_type = scope.get("type")
        if scope_type not in {"http", "websocket"}:
            await self._app(scope, receive, send)
            return
        raw_path = scope.get("raw_path")
        if isinstance(raw_path, bytes):
            try:
                candidate = raw_path.decode("ascii").split("?", 1)[0]
            except UnicodeDecodeError:
                candidate = ""
        else:
            candidate = str(scope.get("path", ""))
        if self.is_allowed(candidate):
            await self._app(scope, receive, send)
            return
        if scope_type == "websocket":
            await send({"type": "websocket.close", "code": 1008})
            return
        body = b'{"status_code":404,"detail":"Not Found"}'
        await send(
            {
                "type": "http.response.start",
                "status": 404,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(body)).encode("ascii")),
                ],
            }
        )
        await send({"type": "http.response.body", "body": body})


class SecurityPlugin(InitPlugin):
    """Init plugin wiring authentication, guards, CSRF protection, rate limiting, and SecurityContext DI.

    The rate limiter and CSRF middleware are built once from the configuration,
    so an instance registered on several applications enforces and exposes the
    same objects on each of them.
    """

    __slots__ = (
        "_client_hops",
        "_config",
        "_csrf_exclude_patterns",
        "_csrf_middleware",
        "_exclude_patterns",
        "_guards",
        "_hmac_audience",
        "_hmac_issuer",
        "_iap_source",
        "_iap_sources",
        "_identity_request_type",
        "_jwks_audience",
        "_jwks_issuer",
        "_jwks_verifier",
        "_jwt_auth",
        "_lowered_headers_type",
        "_owns_iap_sources",
        "_owns_jwks_verifier",
        "_rate_limit_exclude_patterns",
        "_rate_limiter",
        "_security_context_provider",
        "_state_key",
    )

    def __init__(
        self,
        config: SecurityConfig | None = None,
        *,
        guards: Sequence[Callable[..., Any]] = (),
        jwt_auth: JWTAuthGuard | None = None,
        jwks: JWKSConfig | JWKSVerifier | None = None,
        iap_source: Any | None = None,
        security_context_provider: Callable[..., Any] | None = None,
        state_key: str = "security_config",
    ) -> None:
        """Initialize the security plugin with configuration, guards, and optional authentication sources.

        ``SecurityConfig.jwt_issuer`` and ``jwt_audience`` apply to ``jwt_auth``
        tokens when the guard has no issuer or audience of its own, and to
        ``jwks`` tokens in addition to the verifier's own checks.
        """
        self._config = config or SecurityConfig()
        self._guards = tuple(guards)
        self._jwt_auth = jwt_auth
        self._security_context_provider = security_context_provider
        self._state_key = state_key

        rate_limit = self._config.rate_limit
        self._rate_limiter = RateLimiter(rate_limit) if rate_limit is not None else None
        self._client_hops = rate_limit.trusted_proxy_hops if rate_limit is not None else 1
        self._csrf_middleware = CsrfMiddleware(self._config.csrf) if self._config.csrf is not None else None
        self._exclude_patterns = _normalize_exclude_patterns(self._config.exclude_paths)
        self._rate_limit_exclude_patterns = (
            _normalize_exclude_patterns((*self._config.exclude_paths, *rate_limit.exclude_paths))
            if rate_limit is not None and rate_limit.exclude_paths
            else self._exclude_patterns
        )
        self._csrf_exclude_patterns = (
            _normalize_exclude_patterns((*self._config.exclude_paths, *self._config.csrf.exclude_paths))
            if self._config.csrf is not None and self._config.csrf.exclude_paths
            else self._exclude_patterns
        )

        guard_has_issuer = jwt_auth is not None and jwt_auth.issuer is not None
        guard_has_audience = jwt_auth is not None and jwt_auth.audience is not None
        self._hmac_issuer = None if guard_has_issuer else self._config.jwt_issuer
        self._hmac_audience = None if guard_has_audience else self._config.jwt_audience

        if isinstance(jwks, JWKSConfig):
            resolved_jwks = msgspec.structs.replace(
                jwks,
                issuer=jwks.issuer if jwks.issuer is not None else self._config.jwt_issuer,
                audience=jwks.audience if jwks.audience is not None else self._config.jwt_audience,
            )
            self._jwks_verifier: JWKSVerifier | None = JWKSVerifier(resolved_jwks)
            self._owns_jwks_verifier = True
        else:
            self._jwks_verifier = jwks
            self._owns_jwks_verifier = False

        verifier_config = self._jwks_verifier.config if self._jwks_verifier is not None else None
        verifier_has_issuer = verifier_config is not None and verifier_config.issuer is not None
        verifier_has_audience = verifier_config is not None and verifier_config.audience is not None
        self._jwks_issuer = None if verifier_has_issuer else self._config.jwt_issuer
        self._jwks_audience = None if verifier_has_audience else self._config.jwt_audience

        iap_entries: list[tuple[str, str, Any]] = []
        self._owns_iap_sources = False
        if iap_source is not None:
            header_name = str(getattr(iap_source, "header_name", "x-goog-iap-jwt-assertion")).lower()
            iap_entries.append(("iap", header_name, iap_source))
        elif self._config.iap is not None:
            identity_mod = ensure_module("vertebra.agent.core.identity")
            raw_iap_configs = (
                (self._config.iap,) if isinstance(self._config.iap, IapConfig) else tuple(self._config.iap)
            )
            for iap_cfg in raw_iap_configs:
                source = identity_mod.IapIdentitySource(
                    iap_cfg.audience,
                    header_name=iap_cfg.header_name,
                    issuer=iap_cfg.issuer,
                    key_url=iap_cfg.key_url,
                    key_cache_seconds=iap_cfg.key_cache_seconds,
                    jwks=iap_cfg.jwks,
                    min_refresh_interval_seconds=iap_cfg.min_refresh_interval_seconds,
                    max_assertion_bytes=iap_cfg.max_assertion_bytes,
                    max_jwks_bytes=iap_cfg.max_jwks_bytes,
                    max_lifetime_seconds=iap_cfg.max_lifetime_seconds,
                    subject_required=iap_cfg.subject_required,
                    additional_claim_names=iap_cfg.additional_claim_names,
                    algorithms=iap_cfg.algorithms,
                    allow_loopback_http=iap_cfg.allow_loopback_http,
                )
                iap_entries.append((iap_cfg.name, iap_cfg.header_name, source))
            self._owns_iap_sources = True
        elif self._config.enable_iap:
            if not self._config.jwt_audience:
                msg = "SecurityConfig.enable_iap requires SecurityConfig.jwt_audience"
                raise ValueError(msg)
            identity_mod = ensure_module("vertebra.agent.core.identity")
            source = identity_mod.IapIdentitySource(self._config.jwt_audience)
            iap_entries.append(("iap", source.header_name, source))
            self._owns_iap_sources = True

        self._iap_sources: tuple[tuple[str, str, Any], ...] = tuple(iap_entries)
        self._iap_source: Any | None = self._iap_sources[0][2] if self._iap_sources else None
        self._identity_request_type: Any = (
            ensure_module("vertebra.agent.core.identity").IdentityRequest if self._iap_sources else None
        )
        self._lowered_headers_type: Any = (
            ensure_module("vertebra.agent.core.context").LoweredHeaders if self._iap_sources else None
        )

    @property
    def config(self) -> SecurityConfig:
        """Return the aggregate SecurityConfig."""
        return self._config

    @property
    def csrf_middleware(self) -> CsrfMiddleware | None:
        """Return the constructed CsrfMiddleware when CSRF protection is configured."""
        return self._csrf_middleware

    @property
    def rate_limiter(self) -> RateLimiter | None:
        """Return the constructed RateLimiter when rate limiting is configured."""
        return self._rate_limiter

    @property
    def jwt_auth(self) -> JWTAuthGuard | None:
        """Return the configured HMAC JWTAuthGuard when present."""
        return self._jwt_auth

    @property
    def jwks_verifier(self) -> JWKSVerifier | None:
        """Return the configured JWKSVerifier when asymmetric JWKS verification is enabled."""
        return self._jwks_verifier

    @property
    def iap_source(self) -> Any | None:
        """Return the primary configured IAP identity source when enabled."""
        return self._iap_source

    @property
    def iap_sources(self) -> tuple[Any, ...]:
        """Return all configured IAP identity sources in evaluation order."""
        return tuple(source for _name, _header, source in self._iap_sources)

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        """Register security configuration, authentication providers, guards, CSRF, and rate limiting."""
        app_config.state[self._state_key] = self._config
        app_config.state["security_plugin"] = self
        app_config.dependencies.setdefault(
            SecurityConfig,
            Provider.value(self._config, key=SecurityConfig, scope="app"),
        )

        if self._rate_limiter is not None:
            app_config.state["rate_limiter"] = self._rate_limiter
            app_config.dependencies.setdefault(
                RateLimiter,
                Provider.value(self._rate_limiter, key=RateLimiter, scope="app"),
            )
            app_config.dependencies.setdefault(
                "rate_limiter",
                Provider.value(self._rate_limiter, key="rate_limiter", scope="app"),
            )
            app_config.guards.append(self._make_rate_limit_guard(self._rate_limiter, self._rate_limit_exclude_patterns))

        if self._csrf_middleware is not None:
            app_config.state["csrf_middleware"] = self._csrf_middleware
            app_config.dependencies.setdefault(
                CsrfMiddleware,
                Provider.value(self._csrf_middleware, key=CsrfMiddleware, scope="app"),
            )
            app_config.dependencies.setdefault(
                "csrf_middleware",
                Provider.value(self._csrf_middleware, key="csrf_middleware", scope="app"),
            )
            app_config.guards.append(self._make_csrf_guard(self._csrf_middleware, self._csrf_exclude_patterns))

        if self._jwt_auth is not None:
            app_config.state["jwt_auth"] = self._jwt_auth
            app_config.dependencies.setdefault(
                JWTAuthGuard,
                Provider.value(self._jwt_auth, key=JWTAuthGuard, scope="app"),
            )

        if self._jwks_verifier is not None:
            app_config.state["jwks_verifier"] = self._jwks_verifier
            app_config.dependencies.setdefault(
                JWKSVerifier,
                Provider.value(self._jwks_verifier, key=JWKSVerifier, scope="app"),
            )
            if self._owns_jwks_verifier:
                app_config.on_shutdown.append(self._close_jwks)

        if self._owns_iap_sources and self._iap_sources:
            app_config.on_shutdown.append(self._close_iap_sources)

        for guard in self._guards:
            app_config.guards.append(guard)

        has_auth_source = (
            self._security_context_provider is not None
            or self._jwt_auth is not None
            or self._jwks_verifier is not None
            or self._iap_source is not None
        )
        if self._security_context_provider is not None:
            ctx_fn = self._security_context_provider
        elif self._jwks_verifier is not None:
            ctx_fn = self._make_async_context_provider()
        elif self._jwt_auth is not None or self._iap_source is not None:
            ctx_fn = self._make_sync_context_provider()
        else:
            ctx_fn = SecurityPlugin._default_security_context

        app_config.dependencies.setdefault(
            SecurityContext,
            Provider(ctx_fn, key=SecurityContext, scope="request"),
        )
        app_config.dependencies.setdefault(
            "security_context",
            Provider(SecurityPlugin._alias_security_context, key="security_context", scope="request"),
        )
        if has_auth_source:
            app_config.dependencies.setdefault(
                Principal,
                Provider(SecurityPlugin._principal_from_security_context, key=Principal, scope="request"),
            )
        return app_config

    async def _close_jwks(self) -> None:
        """Close plugin-owned JWKS HTTP clients during application shutdown."""
        if self._jwks_verifier is not None:
            self._jwks_verifier.close()
            await self._jwks_verifier.aclose()

    def _close_iap_sources(self) -> None:
        """Close plugin-owned IAP HTTP clients during application shutdown."""
        for _name, _header, source in self._iap_sources:
            close_fn = getattr(source, "close", None)
            if callable(close_fn):
                close_fn()

    def _make_rate_limit_guard(
        self,
        limiter: RateLimiter,
        exclude_patterns: _NormalizedExcludePatterns,
    ) -> Callable[..., bool]:
        """Build a compiled request guard enforcing token-bucket rate limits.

        Requests without a usable client key share the empty key, which no
        forwarded hop can produce because empty hops are dropped.
        """
        config = limiter.config
        key_header = config.key_header.lower() if config.key_header else None
        trusted_hops = config.trusted_proxy_hops
        retry_after = str(max(1, math.ceil(config.window_seconds / config.requests_per_window)))
        allow = limiter.allow
        matches_excluded = _matches_excluded_path
        forwarded_hop = SecurityPlugin._forwarded_hop

        def enforce_rate_limit(request: Request | None = None) -> bool:
            if request is None or matches_excluded(request.path, exclude_patterns):
                return True
            client_key = None
            if key_header is not None:
                client_key = forwarded_hop(request.headers.get_all(key_header), trusted_hops)
            if not allow(client_key or ""):
                raise TooManyRequestsException(
                    "Rate limit exceeded",
                    headers={"Retry-After": retry_after},
                )
            return True

        return enforce_rate_limit

    def _make_csrf_guard(
        self,
        middleware: CsrfMiddleware,
        exclude_patterns: _NormalizedExcludePatterns,
    ) -> Callable[..., bool]:
        """Build a compiled request guard enforcing signed double-submit CSRF tokens on unsafe methods.

        The method is checked before any header is read, and only the token
        header and the ``Cookie`` field lines are read after that.
        """
        config = middleware.config
        safe_methods = config.safe_methods
        header_name = config.header_name.lower()
        cookie_name = config.cookie_name
        verify_tokens = middleware.verify_tokens
        matches_excluded = _matches_excluded_path
        find_cookie = SecurityPlugin._find_cookie

        def enforce_csrf(request: Request | None = None) -> bool:
            if request is None or request.method in safe_methods:
                return True
            if matches_excluded(request.path, exclude_patterns):
                return True
            headers = request.headers
            cookie_token = find_cookie(headers.get_all("cookie"), cookie_name)
            if not verify_tokens(headers.get(header_name), cookie_token):
                raise PermissionDeniedError("CSRF token missing or invalid")
            return True

        return enforce_csrf

    def _make_sync_context_provider(self) -> Callable[..., SecurityContext]:
        """Build a synchronous request SecurityContext provider backed by JWTAuthGuard and/or IAP."""
        read_request = self._read_request_context
        resolve_principal = self._resolve_principal_sync

        def resolve_security_context(request: Request | None = None) -> SecurityContext:
            if request is None:
                return SecurityContext()
            headers, client_ip, excluded, raw_path = read_request(request)
            principal = resolve_principal(headers, excluded, raw_path)
            return SecurityContext(principal=principal, client_ip=client_ip, headers=headers)

        return resolve_security_context

    def _make_async_context_provider(self) -> Callable[..., Any]:
        """Build an asynchronous request SecurityContext provider backed by JWKSVerifier, JWTAuthGuard, or IAP."""
        read_request = self._read_request_context
        resolve_principal = self._resolve_principal_async

        async def resolve_security_context_async(request: Request | None = None) -> SecurityContext:
            if request is None:
                return SecurityContext()
            headers, client_ip, excluded, raw_path = read_request(request)
            principal = await resolve_principal(headers, excluded, raw_path)
            return SecurityContext(principal=principal, client_ip=client_ip, headers=headers)

        return resolve_security_context_async

    def _read_request_context(self, request: Request) -> tuple[dict[str, str], str, bool, str | None]:
        """Extract lowercased request headers, trusted client IP, exclusion status, and ASCII raw path."""
        if self._lowered_headers_type is not None:
            headers: dict[str, str] = self._lowered_headers_type.from_pairs(request.headers.items(), lowered=True)
        else:
            headers = request.headers_dict()
        if "x-forwarded-for" in headers:
            hop = SecurityPlugin._forwarded_hop(request.headers.get_all("x-forwarded-for"), self._client_hops)
            client_ip = hop or "127.0.0.1"
        else:
            client_ip = "127.0.0.1"
        excluded = _matches_excluded_path(request.path, self._exclude_patterns)
        raw_path = _decode_request_raw_path(request)
        return headers, client_ip, excluded, raw_path

    def _resolve_principal_sync(
        self,
        headers: dict[str, str],
        excluded: bool,
        raw_path: str | None = None,
    ) -> Principal | None:
        """Verify inbound IAP or HMAC JWT headers synchronously and return a Principal."""
        if self._iap_sources:
            iap_principal = self._resolve_iap_principal(headers, excluded, raw_path)
            if iap_principal is not None:
                return iap_principal
        return self._resolve_hmac_principal(headers.get("authorization"), excluded)

    async def _resolve_principal_async(
        self,
        headers: dict[str, str],
        excluded: bool,
        raw_path: str | None = None,
    ) -> Principal | None:
        """Verify inbound IAP, JWKS, or HMAC JWT headers asynchronously and return a Principal.

        IAP verification can fetch signing keys over blocking I/O, so it runs on a worker thread.
        A mechanism signalling ``NoCredentials`` (or returning an identity with no authenticated
        subject) falls through to the next configured mechanism or Bearer verification.
        """
        if self._iap_sources and any(header_name in headers for _name, header_name, _src in self._iap_sources):
            iap_principal = await anyio.to_thread.run_sync(self._resolve_iap_principal, headers, excluded, raw_path)
            if iap_principal is not None:
                return iap_principal

        auth_header = headers.get("authorization")
        verifier = self._jwks_verifier
        jwks_rejection: ValueError | None = None
        if verifier is not None and auth_header:
            try:
                authenticated = await verifier.verify_header(
                    auth_header, issuer=self._jwks_issuer, audience=self._jwks_audience
                )
                if authenticated is not None:
                    return Principal.from_jwt(authenticated)
            except JWKSUnavailableError:
                raise
            except ValueError as exc:
                jwks_rejection = exc
        principal = self._resolve_hmac_principal(auth_header, excluded)
        if principal is None and jwks_rejection is not None and not excluded:
            raise NotAuthorizedException(
                "Invalid authentication credentials",
                headers={"WWW-Authenticate": "Bearer"},
            ) from jwks_rejection
        return principal

    def _resolve_iap_principal(
        self,
        headers: dict[str, str],
        excluded: bool,
        raw_path: str | None = None,
    ) -> Principal | None:
        """Verify presented IAP assertion headers in order, falling through on ``NoCredentials``."""
        if not self._iap_sources:
            return None
        identity_req = self._identity_request_type(headers=headers, raw_path=raw_path)
        for _name, header_name, source in self._iap_sources:
            if header_name not in headers:
                continue
            try:
                identity = source.resolve(identity_req)
            except NoCredentials:
                continue
            if identity is None:
                if excluded:
                    return None
                raise NotAuthorizedException("Invalid IAP assertion")
            if not identity.is_authenticated:
                continue
            claims: dict[str, Any] = {}
            extra_claims = getattr(identity, "additional_claims", None)
            if isinstance(extra_claims, Mapping) and extra_claims:
                claims.update(extra_claims)
            for claim_field in ("identity_source", "workforce_identity", "iam_principal", "hd", "azp"):
                claim_val = getattr(identity, claim_field, None)
                if claim_val is not None:
                    claims[claim_field] = claim_val
            subject = identity.user_id or getattr(identity, "iam_principal", None) or identity.email or ""
            return Principal(
                subject=subject,
                email=identity.email,
                tenant_id=identity.tenant_id,
                roles=frozenset(identity.roles),
                scopes=frozenset(identity.scopes),
                claims=claims,
            )
        return None

    def _resolve_hmac_principal(self, auth_header: str | None, excluded: bool) -> Principal | None:
        """Verify a bearer token with the HMAC guard, applying SecurityConfig issuer and audience it lacks."""
        guard = self._jwt_auth
        if guard is None:
            return None
        try:
            authenticated = guard.verify_header(auth_header, issuer=self._hmac_issuer, audience=self._hmac_audience)
        except ValueError as exc:
            if excluded:
                return None
            raise NotAuthorizedException(
                "Invalid authentication credentials",
                headers={"WWW-Authenticate": "Bearer"},
            ) from exc
        return Principal.from_jwt(authenticated) if authenticated is not None else None

    @staticmethod
    def _is_excluded_path(path: str, exclude_paths: tuple[str, ...]) -> bool:
        """Return True when normalized path matches an exclusion or falls under a ``*`` prefix."""
        if not path or not exclude_paths:
            return False
        return _matches_excluded_path(path, _normalize_exclude_patterns(exclude_paths))

    @staticmethod
    def _forwarded_hop(field_lines: list[str], trusted_hops: int) -> str | None:
        """Return the hop ``trusted_hops`` from the right of a forwarded-for field, or None when it has too few.

        Repeated field lines are read as one comma-separated list and empty
        hops are dropped, so entries a client prepends never shift the result.
        """
        hops = [hop for line in field_lines for part in line.split(",") if (hop := part.strip())]
        return hops[-trusted_hops] if len(hops) >= trusted_hops else None

    @staticmethod
    def _find_cookie(cookie_lines: list[str], name: str) -> str | None:
        """Return the first value stored under name in ``Cookie`` field lines, or None when no pair matches.

        Pairs without ``=`` are skipped, so a malformed header yields no value
        instead of an error.
        """
        for line in cookie_lines:
            for pair in line.split(";"):
                key, separator, value = pair.partition("=")
                if separator and key.strip() == name:
                    value = value.strip()
                    if len(value) >= 2 and value[0] == value[-1] == '"':
                        return value[1:-1]
                    return value
        return None

    @staticmethod
    def _alias_security_context(ctx: TypeDependency[SecurityContext]) -> SecurityContext:
        """Expose the typed request SecurityContext under the ``security_context`` name."""
        return ctx

    @staticmethod
    def _principal_from_security_context(ctx: TypeDependency[SecurityContext]) -> Principal | None:
        """Expose the authenticated Principal carried by the request SecurityContext."""
        return ctx.principal

    @staticmethod
    def _default_security_context(
        typed_principal: TypeDependency[Principal | None] = None,
        named_principal: Annotated[Principal | None, Dependency(key="principal")] = None,
    ) -> SecurityContext:
        """Return a SecurityContext holding any DI-provided Principal without reading the request."""
        return SecurityContext(principal=typed_principal if typed_principal is not None else named_principal)


def requires_role(*roles: str, any_role: bool = False) -> Guard:
    """Return a guard requiring all (or any) of the specified roles."""
    return Guard.requires(roles=roles, any_role=any_role)


def requires_scope(*scopes: str) -> Guard:
    """Return a guard requiring all specified OAuth2/OIDC scopes."""
    return Guard.requires(scopes=scopes)


def requires_tenant(allowed_tenants: str | Iterable[str]) -> Guard:
    """Return a guard restricting access to principals belonging to allowed_tenants."""
    tenants = (allowed_tenants,) if isinstance(allowed_tenants, str) else tuple(allowed_tenants)
    return Guard.requires(tenants=tenants)


def requires_capability(*capabilities: str) -> Guard:
    """Return a guard requiring all specified fine-grained capabilities."""
    return Guard.requires(capabilities=capabilities)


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


def _normalize_exclude_patterns(patterns: Iterable[str]) -> _NormalizedExcludePatterns:
    """Pre-normalize exact and ``*``-wildcard exclude paths into an O(1) lookup set and prefix tuple."""
    exact: set[str] = set()
    prefixes: list[str] = []
    for pattern in patterns:
        if pattern.endswith("*"):
            prefixes.append(_normalize_request_path(pattern[:-1]))
        else:
            exact.add(_normalize_request_path(pattern).rstrip("/") or "/")
    return frozenset(exact), tuple(dict.fromkeys(prefixes))


def _matches_excluded_path(path: str, patterns: _NormalizedExcludePatterns) -> bool:
    """Return True when normalized ``path`` matches a pre-normalized exact path or ``*`` prefix."""
    exact, prefixes = patterns
    if not path or (not exact and not prefixes):
        return False
    canonical = _normalize_request_path(path)
    if exact and (canonical.rstrip("/") or "/") in exact:
        return True
    return bool(prefixes) and canonical.startswith(prefixes)


def _principal_from_claims(claims: dict[str, Any]) -> AuthenticatedPrincipal:
    sub = str(claims.get("sub", ""))
    raw_scopes = claims.get("scope") or claims.get("scopes") or ()
    if isinstance(raw_scopes, str):
        scopes = tuple(s for s in raw_scopes.split() if s)
    elif isinstance(raw_scopes, list | tuple):
        scopes = tuple(str(s) for s in raw_scopes)
    else:
        scopes = ()
    return AuthenticatedPrincipal(sub=sub, scopes=scopes, claims=claims)


def _parse_claim_set(raw_value: Any) -> frozenset[str]:
    if isinstance(raw_value, str):
        return frozenset(item for item in raw_value.split() if item)
    if isinstance(raw_value, list | tuple | set | frozenset):
        return frozenset(str(item) for item in raw_value if str(item))
    return frozenset()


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


def _normalize_request_path(path: str) -> str:
    """Collapse redundant slashes and resolve ``.`` and ``..`` segments, preserving a trailing slash."""
    if not path:
        return "/"
    trailing_slash = path.endswith("/") or path.endswith("/.") or path.endswith("/..") or path in {".", ".."}
    parts: list[str] = []
    for segment in path.split("/"):
        if not segment or segment == ".":
            continue
        if segment == "..":
            if parts:
                parts.pop()
            continue
        parts.append(segment)
    if not parts:
        return "/"
    joined = "/" + "/".join(parts)
    return f"{joined}/" if trailing_slash else joined


def _decode_request_raw_path(request: Request) -> str | None:
    """Extract ASCII ``raw_path`` from a native ``Request``, falling back to ``None`` if non-ASCII."""
    try:
        return request.raw_path.decode("ascii")
    except UnicodeDecodeError:
        return None


def collect_guard_security_keys(providers: Mapping[DependencyKey, Provider]) -> list[DependencyKey]:
    """Return the first non-seed security provider key consulted when evaluating security guards."""
    candidates: tuple[DependencyKey, ...] = (SecurityContext, "security_context", Principal, "principal")
    for key in candidates:
        provider = providers.get(key)
        if provider is not None and not provider.is_seed:
            return [key]
    return []
