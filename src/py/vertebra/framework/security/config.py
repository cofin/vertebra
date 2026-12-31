"""Security configuration structs and request-path audience resolvers."""

import math
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal

import msgspec

from vertebra.framework.security.headers import SecurityHeadersConfig
from vertebra.framework.security.policy import AuthenticationMechanism
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.validation import contains_control_or_whitespace, validate_https_url

if TYPE_CHECKING:
    from vertebra._vertebra import Request
    from vertebra.framework.security.rate_limit import RateLimitStore
    from vertebra.framework.security.revocation import AccessTokenRevocationStore, SecurityEpochStore

__all__ = (
    "CsrfConfig",
    "IapConfig",
    "JWKSConfig",
    "RateLimitConfig",
    "RequestPathAudience",
    "SecurityConfig",
    "TokenCookieConfig",
    "TokenRouteConfig",
)

type CsrfSameSite = Literal["lax", "strict", "none"]
type TokenCookieSameSite = Literal["lax", "strict", "none"]


class CsrfConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Cross-Site Request Forgery protection configuration.

    ``secret`` keys the HMAC-SHA256 signature carried by every token, so only
    tokens issued by ``CsrfMiddleware.generate_token`` pass verification.
    """

    secret: str
    cookie_name: str = "vtb_csrf"
    header_name: str = "x-csrf-token"
    safe_methods: frozenset[str] = frozenset({"GET", "HEAD", "OPTIONS", "TRACE", "QUERY"})
    exclude_paths: tuple[str, ...] = ()
    secure: bool = True
    samesite: CsrfSameSite = "lax"
    path: str = "/"
    domain: str | None = None
    httponly: bool = False
    allow_insecure: bool = False
    ttl_seconds: float | None = 3600.0
    bind_session: bool = False

    def __post_init__(self) -> None:
        """Validate secret strength, cookie transport flags, prefix constraints, and token safety."""
        raw_secret: object = self.secret
        if type(raw_secret) is not str or not raw_secret.strip():
            msg = "CsrfConfig.secret must be a non-empty string"
            raise ValueError(msg)
        if len(raw_secret.encode("utf-8")) < _MIN_HMAC_SECRET_BYTES:
            msg = f"CsrfConfig.secret must be at least {_MIN_HMAC_SECRET_BYTES} UTF-8 bytes"
            raise ValueError(msg)
        raw_secure: object = self.secure
        raw_allow_insecure: object = self.allow_insecure
        raw_httponly: object = self.httponly
        raw_bind_session: object = self.bind_session
        if type(raw_secure) is not bool:
            msg = "CsrfConfig.secure must be a boolean"
            raise ImproperConfigurationError(msg)
        if type(raw_allow_insecure) is not bool:
            msg = "CsrfConfig.allow_insecure must be a boolean"
            raise ImproperConfigurationError(msg)
        if type(raw_httponly) is not bool:
            msg = "CsrfConfig.httponly must be a boolean"
            raise ImproperConfigurationError(msg)
        if type(raw_bind_session) is not bool:
            msg = "CsrfConfig.bind_session must be a boolean"
            raise ImproperConfigurationError(msg)
        if self.ttl_seconds is not None:
            raw_ttl: Any = self.ttl_seconds
            if (
                isinstance(raw_ttl, bool)
                or not isinstance(raw_ttl, (int, float))
                or not math.isfinite(raw_ttl)
                or raw_ttl <= 0
            ):
                msg = "CsrfConfig.ttl_seconds must be a finite positive number"
                raise ValueError(msg)
        if self.secure and self.allow_insecure:
            msg = "CsrfConfig cannot set both secure=True and allow_insecure=True"
            raise ImproperConfigurationError(msg)
        if not self.secure and not self.allow_insecure:
            msg = "CsrfConfig requires allow_insecure=True when secure=False"
            raise ImproperConfigurationError(msg)
        samesite: object = self.samesite
        if samesite not in ("lax", "strict", "none"):
            msg = f"Unsupported CsrfConfig.samesite value: {self.samesite!r}"
            raise ValueError(msg)
        if self.samesite == "none" and not self.secure:
            msg = "CsrfConfig requires secure=True when samesite='none'"
            raise ValueError(msg)
        if not self.cookie_name or any(ch in _COOKIE_TOKEN_FORBIDDEN for ch in self.cookie_name):
            msg = "CsrfConfig.cookie_name must be a valid non-empty HTTP cookie token"
            raise ValueError(msg)
        if not self.path or any(ch in _COOKIE_ATTR_FORBIDDEN for ch in self.path):
            msg = "CsrfConfig.path must be a non-empty path without ';' or CR/LF"
            raise ValueError(msg)
        if self.domain is not None and (
            not self.domain.strip() or any(ch in _COOKIE_TOKEN_FORBIDDEN for ch in self.domain)
        ):
            msg = "CsrfConfig.domain must be a valid domain without whitespace, ';', or CR/LF"
            raise ValueError(msg)
        if self.cookie_name.startswith("__Host-") and (not self.secure or self.path != "/" or self.domain is not None):
            msg = f"Cookie {self.cookie_name!r} uses '__Host-' and requires secure=True, path='/', and domain=None"
            raise ImproperConfigurationError(msg)
        if self.cookie_name.startswith("__Secure-") and not self.secure:
            msg = f"Cookie {self.cookie_name!r} uses '__Secure-' and requires secure=True"
            raise ImproperConfigurationError(msg)

    def __repr__(self) -> str:
        """Return a redacted representation omitting the HMAC signing secret."""
        return (
            f"CsrfConfig(secret=<redacted>, cookie_name={self.cookie_name!r}, "
            f"header_name={self.header_name!r}, safe_methods={self.safe_methods!r}, "
            f"exclude_paths={self.exclude_paths!r}, secure={self.secure!r}, "
            f"samesite={self.samesite!r}, path={self.path!r}, domain={self.domain!r}, "
            f"httponly={self.httponly!r}, allow_insecure={self.allow_insecure!r}, "
            f"ttl_seconds={self.ttl_seconds!r}, bind_session={self.bind_session!r})"
        )


class RateLimitConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Rate limit configuration supporting process-local Rust token buckets and shared async stores.

    When both ``store`` and ``store_url`` are ``None``, requests are checked synchronously against
    a process-local Rust ``RateLimitGuard`` token bucket. When ``store`` or ``store_url`` is
    configured, requests are checked asynchronously against the shared ``RateLimitStore`` backend
    with ``fail_closed=True`` by default (returning HTTP 503 on store outages).

    By default, the client key is extracted via ``key_extractor`` if supplied, or from the
    ``trusted_proxy_hops`` entry counted from the right of ``key_header``, falling back to
    ``request.client[0]`` when available or a shared empty bucket when absent.

    ``max_keys`` bounds the number of tracked client keys in the process-local native limiter.
    Once it is reached, idle full buckets are dropped first and, if the table is still full,
    the oldest tracked key is evicted.
    """

    requests_per_window: int = 100
    window_seconds: float = 60
    key_header: str | None = "x-forwarded-for"
    trusted_proxy_hops: int = 1
    max_keys: int = 65536
    exclude_paths: tuple[str, ...] = ()
    store: "RateLimitStore | None" = None
    store_url: str | None = None
    store_key_prefix: str = "vertebra:rate_limit"
    key_extractor: "Callable[[Request], str | None] | None" = None
    fail_closed: bool = True
    limit: int | None = None

    def __post_init__(self) -> None:
        """Reject invalid limits, windows, hop counts, key bounds, flags, or conflicting store settings."""
        for field_name in ("requests_per_window", "trusted_proxy_hops", "max_keys"):
            value = getattr(self, field_name)
            if isinstance(value, bool) or value < 1:
                msg = f"RateLimitConfig.{field_name} must be at least 1"
                raise ValueError(msg)
        raw_window: Any = self.window_seconds
        if (
            isinstance(raw_window, bool)
            or not isinstance(raw_window, (int, float))
            or not math.isfinite(raw_window)
            or raw_window <= 0
        ):
            msg = "RateLimitConfig.window_seconds must be a finite positive number"
            raise ValueError(msg)
        if self.limit is not None:
            raw_limit: Any = self.limit
            if type(raw_limit) is not int or raw_limit < 1:
                msg = "RateLimitConfig.limit must be at least 1"
                raise ValueError(msg)
        raw_fail_closed: object = self.fail_closed
        if type(raw_fail_closed) is not bool:
            msg = "RateLimitConfig.fail_closed must be a boolean"
            raise ImproperConfigurationError(msg)
        if self.store is not None and self.store_url is not None:
            msg = "RateLimitConfig cannot set both store and store_url"
            raise ImproperConfigurationError(msg)
        if self.store_url is not None and not self.store_url.strip():
            msg = "RateLimitConfig.store_url must be a non-empty URL string"
            raise ImproperConfigurationError(msg)
        if not self.store_key_prefix.strip() or not self.store_key_prefix.strip(":"):
            msg = "RateLimitConfig.store_key_prefix must be non-empty"
            raise ImproperConfigurationError(msg)

    @property
    def effective_limit(self) -> int:
        """Effective per-window request limit, honoring ``limit`` when explicitly supplied."""
        return self.limit if self.limit is not None else self.requests_per_window


class RequestPathAudience:
    """Derive exact expected JWT audiences by joining strict HTTPS origins to a request's raw path.

    Never reads ``Host`` or ``X-Forwarded-*`` headers. Rejects non-ASCII paths, fragments,
    control characters, whitespace, and relative paths.
    """

    __slots__ = ("_origins",)

    def __init__(self, origins: str | Sequence[str]) -> None:
        """Initialize with one or more strict ``https://host[:port]`` origins."""
        raw: Any = (origins,) if isinstance(origins, str) else origins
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
        """Immutable tuple of validated strict HTTPS origins."""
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
    """Default expected audience applied to JWT guards when they declare none."""
    iap: IapConfig | Sequence[IapConfig] | None = None
    """Optional single ``IapConfig`` or sequence of ``IapConfig`` with distinct names and headers."""
    csrf: CsrfConfig | None = None
    """Optional signed double-submit CSRF protection configuration."""
    rate_limit: RateLimitConfig | None = None
    """Optional token-bucket or shared-store rate limiting configuration."""
    exclude_paths: tuple[str, ...] = ("/health", "/healthz", "/readyz")
    """Paths excluded from automatic security enforcement."""
    require_default: bool = False
    """When True, routes without explicit ``auth=`` require authentication by default."""
    exclude_opt_key: str = "exclude_from_auth"
    """Route ``opt`` key excluding a route from authentication when truthy."""
    csrf_exempt_header_credentials: bool = False
    """Exempt verified header-only credentials from CSRF when security cookies and sessions are absent."""
    headers: SecurityHeadersConfig | None = None
    """Optional opt-in browser security response headers and CSP configuration."""
    session_cookie: str | None = None
    """Optional session cookie name used for CSRF header-credential cookie disjointness checks."""
    binding_cookie: str | None = None
    """Optional session binding cookie name used for CSRF header-credential cookie disjointness checks."""
    mechanisms: tuple[Any, ...] = ()
    """Registered authentication mechanisms participating in layered route policies."""
    identity_resolver: Any = None
    """Optional sync or async callable enriching a verified ``Principal`` with a domain user."""
    authorization_resolver: Any = None
    """Optional sync or async callable resolving a request ``AuthorizationSnapshot``."""
    revocation_store: "AccessTokenRevocationStore | None" = None
    """Optional async access-token JTI revocation store wired into JWT/JWKS verification and DI."""
    epoch_store: "SecurityEpochStore | None" = None
    """Optional async security-epoch store enforcing per-subject ``se`` claims on built-in JWT authentication."""
    token_cookies: "TokenCookieConfig | None" = None
    """Optional RFC 6265bis HttpOnly cookie configuration for access and refresh JWTs."""

    def __post_init__(self) -> None:
        """Validate IAP uniqueness, CSRF exemption prerequisites, headers, opt keys, and mechanisms."""
        raw_require_default: object = self.require_default
        if type(raw_require_default) is not bool:
            msg = "SecurityConfig.require_default must be a boolean"
            raise ImproperConfigurationError(msg)
        raw_exempt: object = self.csrf_exempt_header_credentials
        if type(raw_exempt) is not bool:
            msg = "SecurityConfig.csrf_exempt_header_credentials must be a boolean"
            raise ImproperConfigurationError(msg)
        if self.csrf_exempt_header_credentials and self.csrf is None:
            msg = "SecurityConfig.csrf_exempt_header_credentials=True requires CsrfConfig"
            raise ImproperConfigurationError(msg)
        raw_opt_key: Any = self.exclude_opt_key
        if type(raw_opt_key) is not str or not raw_opt_key.strip():
            msg = "SecurityConfig.exclude_opt_key must be a non-empty string"
            raise ImproperConfigurationError(msg)
        if raw_opt_key != raw_opt_key.strip():
            msgspec.structs.force_setattr(self, "exclude_opt_key", raw_opt_key.strip())
        raw_headers: Any = self.headers
        if raw_headers is not None and not isinstance(raw_headers, SecurityHeadersConfig):
            msg = "SecurityConfig.headers must be a SecurityHeadersConfig instance or None"
            raise ImproperConfigurationError(msg)
        raw_token_cookies: Any = self.token_cookies
        if raw_token_cookies is not None and not isinstance(raw_token_cookies, TokenCookieConfig):
            msg = "SecurityConfig.token_cookies must be a TokenCookieConfig instance or None"
            raise ImproperConfigurationError(msg)

        raw_mechanisms: Any = self.mechanisms
        if raw_mechanisms:
            coerced_mechs: list[AuthenticationMechanism] = []
            seen_mech_names: set[str] = set()
            for entry in raw_mechanisms:
                as_mech = getattr(entry, "as_mechanism", None)
                resolved = as_mech() if callable(as_mech) else entry
                if not isinstance(resolved, AuthenticationMechanism):
                    msg = (
                        f"SecurityConfig.mechanisms entries must be AuthenticationMechanism, got {type(entry).__name__}"
                    )
                    raise ImproperConfigurationError(msg)
                if resolved.name in seen_mech_names:
                    msg = f"Duplicate authentication mechanism name: {resolved.name!r}"
                    raise ImproperConfigurationError(msg)
                seen_mech_names.add(resolved.name)
                coerced_mechs.append(resolved)
            msgspec.structs.force_setattr(self, "mechanisms", tuple(coerced_mechs))
        elif not isinstance(raw_mechanisms, tuple):
            msgspec.structs.force_setattr(self, "mechanisms", ())

        if self.iap is None:
            return
        configs: tuple[Any, ...] = (self.iap,) if isinstance(self.iap, IapConfig) else tuple(self.iap)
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
    require_exp: bool = True
    """When True, reject tokens lacking an ``exp`` claim."""
    subject_required: bool = True
    """When True, reject tokens lacking a non-empty string ``sub`` claim."""


class TokenCookieConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """RFC 6265bis HttpOnly cookie delivery configuration for access and refresh tokens."""

    access_cookie_name: str = "__Host-vtb-access"
    refresh_cookie_name: str = "__Host-vtb-refresh"
    secure: bool = True
    same_site: TokenCookieSameSite = "lax"
    path: str = "/"
    refresh_path: str | None = None
    domain: str | None = None
    allow_insecure: bool = False

    def __post_init__(self) -> None:
        """Validate transport flags, RFC 6265bis cookie prefixes, names, paths, and domain."""
        raw_secure: object = self.secure
        raw_allow_insecure: object = self.allow_insecure
        if type(raw_secure) is not bool:
            msg = "TokenCookieConfig.secure must be a boolean"
            raise ImproperConfigurationError(msg)
        if type(raw_allow_insecure) is not bool:
            msg = "TokenCookieConfig.allow_insecure must be a boolean"
            raise ImproperConfigurationError(msg)
        if self.secure and self.allow_insecure:
            msg = "TokenCookieConfig cannot set both secure=True and allow_insecure=True"
            raise ImproperConfigurationError(msg)
        if not self.secure and not self.allow_insecure:
            msg = "TokenCookieConfig requires allow_insecure=True when secure=False"
            raise ImproperConfigurationError(msg)
        same_site: object = self.same_site
        if same_site not in ("lax", "strict", "none"):
            msg = f"Unsupported TokenCookieConfig.same_site value: {self.same_site!r}"
            raise ImproperConfigurationError(msg)
        if self.same_site == "none" and not self.secure:
            msg = "TokenCookieConfig requires secure=True when same_site='none'"
            raise ImproperConfigurationError(msg)
        if not _is_valid_cookie_name(self.access_cookie_name):
            msg = "TokenCookieConfig.access_cookie_name must be a valid HTTP cookie token"
            raise ImproperConfigurationError(msg)
        if not _is_valid_cookie_name(self.refresh_cookie_name):
            msg = "TokenCookieConfig.refresh_cookie_name must be a valid HTTP cookie token"
            raise ImproperConfigurationError(msg)
        if self.access_cookie_name == self.refresh_cookie_name:
            msg = "TokenCookieConfig.access_cookie_name and refresh_cookie_name must differ"
            raise ImproperConfigurationError(msg)
        if not _is_valid_cookie_path(self.path):
            msg = "TokenCookieConfig.path must be an absolute path without whitespace, ';', or control chars"
            raise ImproperConfigurationError(msg)
        if self.refresh_path is not None and not _is_valid_cookie_path(self.refresh_path):
            msg = "TokenCookieConfig.refresh_path must be an absolute path without whitespace, ';', or control chars"
            raise ImproperConfigurationError(msg)
        if self.domain is not None and not _is_valid_cookie_domain(self.domain):
            msg = "TokenCookieConfig.domain must be a valid domain without whitespace, ';', or control chars"
            raise ImproperConfigurationError(msg)
        if self.access_cookie_name.startswith("__Host-") and (
            not self.secure or self.path != "/" or self.domain is not None
        ):
            msg = (
                f"Cookie {self.access_cookie_name!r} uses '__Host-' and requires secure=True, path='/', and domain=None"
            )
            raise ImproperConfigurationError(msg)
        if self.refresh_cookie_name.startswith("__Host-") and (
            not self.secure or self.effective_refresh_path != "/" or self.domain is not None
        ):
            msg = (
                f"Cookie {self.refresh_cookie_name!r} uses '__Host-' and requires "
                "secure=True, effective_refresh_path='/', and domain=None"
            )
            raise ImproperConfigurationError(msg)
        for name in (self.access_cookie_name, self.refresh_cookie_name):
            if name.startswith("__Secure-") and not self.secure:
                msg = f"Cookie {name!r} uses '__Secure-' and requires secure=True"
                raise ImproperConfigurationError(msg)

    @property
    def effective_refresh_path(self) -> str:
        """Path applied to the refresh-token cookie, falling back to ``path`` when ``refresh_path`` is None."""
        return self.refresh_path if self.refresh_path is not None else self.path

    @property
    def cookie_names(self) -> tuple[str, str]:
        """Tuple of ``(access_cookie_name, refresh_cookie_name)``."""
        return (self.access_cookie_name, self.refresh_cookie_name)

    def build_access_cookie_header(self, token: str, *, max_age: int) -> str:
        """Build an HttpOnly ``Set-Cookie`` header carrying an access token."""
        return self._build_active_header(self.access_cookie_name, token, path=self.path, max_age=max_age)

    def build_refresh_cookie_header(self, token: str, *, max_age: int) -> str:
        """Build an HttpOnly ``Set-Cookie`` header carrying a refresh token on ``effective_refresh_path``."""
        return self._build_active_header(
            self.refresh_cookie_name,
            token,
            path=self.effective_refresh_path,
            max_age=max_age,
        )

    def build_expired_access_cookie_header(self) -> str:
        """Build an expired ``Set-Cookie`` header clearing the access-token cookie."""
        return self._build_expired_header(self.access_cookie_name, path=self.path)

    def build_expired_refresh_cookie_header(self) -> str:
        """Build an expired ``Set-Cookie`` header clearing the refresh-token cookie."""
        return self._build_expired_header(self.refresh_cookie_name, path=self.effective_refresh_path)

    def _build_active_header(self, name: str, token: str, *, path: str, max_age: int) -> str:
        if not token or contains_control_or_whitespace(token) or ";" in token:
            msg = "Cookie token value must be non-empty without whitespace, ';', or control characters"
            raise ValueError(msg)
        raw_max_age: object = max_age
        if type(raw_max_age) is not int or max_age < 0:
            msg = "Cookie max_age must be a non-negative integer"
            raise ValueError(msg)
        parts: list[str] = [
            f"{name}={token}",
            f"Path={path}",
            f"Max-Age={max_age}",
        ]
        if self.domain is not None:
            parts.append(f"Domain={self.domain}")
        if self.secure:
            parts.append("Secure")
        parts.append("HttpOnly")
        parts.append(f"SameSite={_SAMESITE_WIRE[self.same_site]}")
        return "; ".join(parts)

    def _build_expired_header(self, name: str, *, path: str) -> str:
        parts: list[str] = [
            f"{name}=",
            f"Path={path}",
            "Max-Age=0",
            f"Expires={_EXPIRED_COOKIE_DATE}",
        ]
        if self.domain is not None:
            parts.append(f"Domain={self.domain}")
        if self.secure:
            parts.append("Secure")
        parts.append("HttpOnly")
        parts.append(f"SameSite={_SAMESITE_WIRE[self.same_site]}")
        return "; ".join(parts)


class TokenRouteConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Paths and metadata for the built-in refresh and logout endpoints."""

    refresh_path: str = "/auth/refresh"
    logout_path: str | None = "/auth/logout"
    tags: tuple[str, ...] = ("auth",)
    include_in_schema: bool = False

    def __post_init__(self) -> None:
        """Validate that endpoint paths are absolute, free of whitespace and control characters, and distinct."""
        for field_name, value in (("refresh_path", self.refresh_path), ("logout_path", self.logout_path)):
            if value is not None and (not value.startswith("/") or contains_control_or_whitespace(value)):
                msg = f"TokenRouteConfig.{field_name} must be an absolute path without whitespace or control characters"
                raise ImproperConfigurationError(msg)
        if self.logout_path is not None and self.logout_path.rstrip("/") == self.refresh_path.rstrip("/"):
            msg = "TokenRouteConfig.refresh_path and logout_path must differ"
            raise ImproperConfigurationError(msg)


_MIN_HMAC_SECRET_BYTES: Final[int] = 32
_COOKIE_TOKEN_FORBIDDEN: Final[frozenset[str]] = frozenset(";= \t\r\n")
_COOKIE_ATTR_FORBIDDEN: Final[frozenset[str]] = frozenset(";\r\n")
_COOKIE_NAME_FORBIDDEN: Final[frozenset[str]] = frozenset('()<>@,;:\\"/[]?={} \t\r\n')
_EXPIRED_COOKIE_DATE: Final[str] = "Thu, 01 Jan 1970 00:00:00 GMT"
_SAMESITE_WIRE: Final[dict[TokenCookieSameSite, str]] = {
    "lax": "Lax",
    "strict": "Strict",
    "none": "None",
}


def _is_valid_cookie_name(value: str) -> bool:
    """Return True when ``value`` is a non-empty RFC 6265 HTTP cookie token."""
    return bool(value) and all(33 <= ord(ch) <= 126 and ch not in _COOKIE_NAME_FORBIDDEN for ch in value)


def _is_valid_cookie_path(value: str) -> bool:
    """Return True when ``value`` is an absolute cookie path free of whitespace, ';', and control characters."""
    return bool(value) and value.startswith("/") and not contains_control_or_whitespace(value) and ";" not in value


def _is_valid_cookie_domain(value: str) -> bool:
    """Return True when ``value`` is a printable cookie domain free of whitespace, ';', and token separators."""
    return (
        bool(value)
        and not contains_control_or_whitespace(value)
        and all(33 <= ord(ch) <= 126 and ch not in _COOKIE_NAME_FORBIDDEN for ch in value)
    )
