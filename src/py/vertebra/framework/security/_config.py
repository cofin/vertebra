"""Security configuration structs and request-path audience resolvers."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import Any

import msgspec

from vertebra.utils.validation import contains_control_or_whitespace, validate_https_url

__all__ = (
    "CsrfConfig",
    "IapConfig",
    "JWKSConfig",
    "RateLimitConfig",
    "RequestPathAudience",
    "SecurityConfig",
)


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

    ``max_keys`` bounds the number of tracked client keys in the native limiter.
    Once it is reached, idle full buckets are dropped first and, if the table is
    still full, the oldest tracked key is evicted.
    """

    requests_per_window: int = 100
    window_seconds: int = 60
    key_header: str | None = "x-forwarded-for"
    trusted_proxy_hops: int = 1
    max_keys: int = 65536
    exclude_paths: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Reject non-positive limits, windows, trusted proxy hop counts, or key bounds."""
        for field_name in ("requests_per_window", "window_seconds", "trusted_proxy_hops", "max_keys"):
            if getattr(self, field_name) < 1:
                msg = f"RateLimitConfig.{field_name} must be at least 1"
                raise ValueError(msg)


class RequestPathAudience:
    """Derive exact expected JWT audiences by joining strict HTTPS origins to a request's raw path.

    Never reads ``Host`` or ``X-Forwarded-*`` headers. Rejects non-ASCII paths, fragments,
    control characters, whitespace, and relative paths.
    """

    __slots__ = ("_origins",)

    def __init__(self, origins: str | Sequence[str]) -> None:
        """Initialize with one or more strict ``https://host[:port]`` origins."""
        raw: object = (origins,) if isinstance(origins, str) else origins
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
    """Optional token-bucket rate limiting configuration."""
    exclude_paths: tuple[str, ...] = ("/health", "/healthz", "/readyz")
    """Paths excluded from automatic security enforcement."""

    def __post_init__(self) -> None:
        """Validate that multiple IAP mechanisms declare distinct names and header names."""
        if self.iap is None:
            return
        configs: tuple[object, ...] = (self.iap,) if isinstance(self.iap, IapConfig) else tuple(self.iap)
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
