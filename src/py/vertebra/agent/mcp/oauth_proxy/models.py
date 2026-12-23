"""OAuth client metadata, PKCE, token records, and shared protocol helpers."""

import asyncio
import base64
import hashlib
import hmac
import ipaddress
import logging
import math
import re
import secrets
import threading
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal
from urllib.parse import parse_qs, quote_plus, unquote_plus, urlencode, urlsplit, urlunsplit

import msgspec

from vertebra._vertebra import AsyncHttpClient
from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.validation import is_disallowed_ip, parse_literal_ip, resolve_os_host_ips
from vertebra.agent.mcp.auth import MCPAuthError
from vertebra.agent.mcp.models import MCPHttpResponse
from vertebra.cache.keys import parse_url_scheme
from vertebra.utils.concurrency import run_sync
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json_bytes
from vertebra.utils.validation import contains_control_or_whitespace, validate_https_url

if TYPE_CHECKING:
    from vertebra.utils.http_client import AsyncHttpRequester

__all__ = (
    "PKCE_METHOD_S256",
    "OAuthProxyConfig",
    "OAuthTokenSet",
    "OIDCDiscoveryDocument",
    "OIDCProxyConfig",
    "PKCEAuthorizationRequest",
    "RegisteredOAuthClient",
    "_AccessTokenRecord",
    "_AuthTransaction",
    "_AuthorizeHandler",
    "_ProxyAuthCode",
    "_RefreshTokenRecord",
    "_append_query_params",
    "_assert_safe_remote_url",
    "_build_requester",
    "_decode_asgi_headers",
    "_extract_upstream_subject",
    "_format_basic_auth",
    "_get_loop_lock",
    "_handle_asgi_lifespan",
    "_json_error",
    "_load_pyjwt",
    "_looks_like_cimd_id",
    "_matches_audiences",
    "_method_not_allowed",
    "_normalize_scopes",
    "_optional_discovered_url",
    "_parse_basic_auth",
    "_parse_expires_at",
    "_parse_scope_field",
    "_parse_single_value_params",
    "_read_asgi_body",
    "_require_discovered_url",
    "_resolve_secret",
    "_send_asgi_response",
    "_sha256_digest",
    "_validate_client_redirect_uri",
    "_validate_endpoint_url",
    "_validate_redirect_uri",
    "_validate_remote_url_host",
    "_validate_resolved_ips",
    "derive_pkce_challenge",
    "generate_pkce_verifier",
    "verify_pkce_s256",
)

_logger = logging.getLogger(__name__)
PKCE_METHOD_S256: Final = "S256"
_METADATA_SERVER_PATH: Final[str] = "/.well-known/oauth-authorization-server"
_METADATA_OIDC_PATH: Final[str] = "/.well-known/openid-configuration"
_PKCE_VERIFIER_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9._~-]{43,128}$")
_PKCE_CHALLENGE_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9_-]{43}$")
_SCOPE_TOKEN_RE: Final[re.Pattern[str]] = re.compile(r"[\x21\x23-\x5b\x5d-\x7e]+")
_BEARER_TOKEN_RE: Final[re.Pattern[str]] = re.compile(r"[a-zA-Z0-9._~+/-]+=*")
_ERROR_TOKEN_RE: Final[re.Pattern[str]] = re.compile(r"^[a-z0-9_]+$")
_LOOPBACK_HOSTS: Final[frozenset[str]] = frozenset({"127.0.0.1", "::1", "localhost"})
_FORBIDDEN_HOST_SUFFIXES: Final[tuple[str, ...]] = (".localhost", ".local", ".internal")
_FORBIDDEN_REDIRECT_SCHEMES: Final[frozenset[str]] = frozenset({"javascript", "data", "vbscript", "file", "blob"})
_DCR_AUTH_METHODS: Final[frozenset[str]] = frozenset({"none", "client_secret_basic", "client_secret_post"})
_SUPPORTED_GRANT_TYPES: Final[frozenset[str]] = frozenset({"authorization_code", "refresh_token", "client_credentials"})
_SUPPORTED_RESPONSE_TYPES: Final[frozenset[str]] = frozenset({"code"})

_LOOPBACK_WILDCARD_RE: Final[re.Pattern[str]] = re.compile(
    r"^http://(127\.0\.0\.1|localhost|\[::1\]):\*((?:/[^\s?#]*)?)$"
)

type _DnsResolver = Callable[[str], Sequence[str] | Awaitable[Sequence[str]]]
type _SecretValue = str | Callable[[], str | Awaitable[str]]
type _UpstreamAuthMethod = Literal["client_secret_basic", "client_secret_post"]
type _ClientAuthMethod = Literal["none", "client_secret_basic", "client_secret_post"]
type _AuthorizeHandler = Callable[[PKCEAuthorizationRequest], Awaitable[str | tuple[str, str | None]]]


def generate_pkce_verifier(length: int = 64) -> str:
    """Generate a high-entropy RFC 7636 PKCE ``code_verifier`` string.

    Args:
        length: Character length of the verifier, between 43 and 128 inclusive.

    Returns:
        An unreserved URL-safe ASCII string suitable for PKCE S256 exchanges.

    Raises:
        MCPAuthError: When ``length`` is outside the RFC 7636 bounds.
    """
    if isinstance(length, bool) or not 43 <= length <= 128:
        raise MCPAuthError("PKCE code_verifier length must be between 43 and 128 characters")
    return secrets.token_urlsafe(length)[:length]


def derive_pkce_challenge(code_verifier: str) -> str:
    """Derive an unpadded base64url SHA-256 PKCE ``code_challenge`` from ``code_verifier``.

    Args:
        code_verifier: RFC 7636 verifier string (43 to 128 unreserved ASCII characters).

    Returns:
        The 43-character base64url-encoded SHA-256 digest without ``=`` padding.

    Raises:
        MCPAuthError: When ``code_verifier`` violates RFC 7636 syntax or length rules.
    """
    if not _PKCE_VERIFIER_RE.fullmatch(code_verifier):
        raise MCPAuthError("Invalid PKCE code_verifier")
    digest = hashlib.sha256(code_verifier.encode("ascii")).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


def verify_pkce_s256(code_verifier: str, expected_challenge: str) -> bool:
    """Verify a PKCE S256 ``code_verifier`` against ``expected_challenge`` in constant time."""
    if not _PKCE_CHALLENGE_RE.fullmatch(expected_challenge):
        return False
    try:
        derived = derive_pkce_challenge(code_verifier)
    except MCPAuthError:
        return False
    return hmac.compare_digest(derived, expected_challenge)


class RegisteredOAuthClient(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Validated OAuth 2.1 client record sourced from preregistration, DCR, or CIMD."""

    client_id: str
    redirect_uris: tuple[str, ...] = ()
    token_endpoint_auth_method: _ClientAuthMethod = "none"
    grant_types: tuple[str, ...] = ("authorization_code", "refresh_token")
    response_types: tuple[str, ...] = ("code",)
    allowed_scopes: tuple[str, ...] | None = None
    client_name: str = ""
    client_secret_hash: bytes | None = None
    issued_at: float = 0.0
    is_cimd: bool = False
    is_dynamic: bool = False

    def __post_init__(self) -> None:
        """Normalize ``allowed_scopes`` when explicitly provided."""
        if self.allowed_scopes is not None:
            msgspec.structs.force_setattr(self, "allowed_scopes", _normalize_scopes(self.allowed_scopes))

    def __repr__(self) -> str:
        """Render client metadata without exposing secret hashes."""
        return (
            f"RegisteredOAuthClient(client_id={self.client_id!r}, "
            f"redirect_uris={self.redirect_uris!r}, "
            f"token_endpoint_auth_method={self.token_endpoint_auth_method!r}, "
            f"has_secret={self.client_secret_hash is not None!r}, "
            f"is_cimd={self.is_cimd!r})"
        )


class OAuthProxyConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Immutable configuration for an interactive OAuth 2.1 MCP authorization proxy."""

    issuer: str
    upstream_authorization_endpoint: str
    upstream_token_endpoint: str
    upstream_client_id: str
    upstream_client_secret: str
    resource: str | None = None
    allowed_redirect_uris: tuple[str, ...] = ()
    default_scopes: tuple[str, ...] = ()
    upstream_scopes: tuple[str, ...] = ()
    upstream_token_auth_method: _UpstreamAuthMethod = "client_secret_basic"
    upstream_pkce: bool = True
    enable_dcr: bool = True
    enable_cimd: bool = True
    allowed_cimd_hosts: tuple[str, ...] | None = None
    allow_insecure_localhost: bool = False
    code_ttl_seconds: float = 300.0
    access_token_ttl_seconds: float = 3600.0
    refresh_token_ttl_seconds: float = 2_592_000.0
    jwt_signing_key: str | bytes | None = None
    jwt_algorithm: str = "HS256"
    jwt_verification_key: str | bytes | None = None
    max_registered_clients: int = 1024
    max_pending_transactions: int = 4096
    max_active_tokens: int = 16_384
    cimd_cache_ttl_seconds: float = 300.0
    max_cimd_bytes: int = 65_536
    cache_url: str | None = None

    def __post_init__(self) -> None:
        """Validate endpoints, redirect allowlists, scopes, and numeric bounds."""
        if self.cache_url is not None:
            parse_url_scheme(self.cache_url)
        _validate_endpoint_url(
            self.issuer,
            allow_insecure_localhost=self.allow_insecure_localhost,
            label="OAuthProxyConfig.issuer",
        )
        _validate_endpoint_url(
            self.upstream_authorization_endpoint,
            allow_insecure_localhost=self.allow_insecure_localhost,
            label="OAuthProxyConfig.upstream_authorization_endpoint",
        )
        _validate_endpoint_url(
            self.upstream_token_endpoint,
            allow_insecure_localhost=self.allow_insecure_localhost,
            label="OAuthProxyConfig.upstream_token_endpoint",
        )
        if self.resource is not None:
            _validate_endpoint_url(
                self.resource,
                allow_insecure_localhost=self.allow_insecure_localhost,
                label="OAuthProxyConfig.resource",
            )
        if not self.upstream_client_id.strip() or contains_control_or_whitespace(self.upstream_client_id):
            raise MCPAuthError("OAuthProxyConfig.upstream_client_id must be a non-empty token")
        if not self.upstream_client_secret or any(ord(ch) < 32 or ord(ch) == 127 for ch in self.upstream_client_secret):
            raise MCPAuthError("OAuthProxyConfig.upstream_client_secret must be non-empty without control characters")
        if self.upstream_token_auth_method not in {"client_secret_basic", "client_secret_post"}:
            raise MCPAuthError("Invalid upstream_token_auth_method")
        for pattern in self.allowed_redirect_uris:
            _validate_allowlist_entry(pattern)
        _normalize_scopes(self.default_scopes)
        _normalize_scopes(self.upstream_scopes)
        if self.allowed_cimd_hosts is not None:
            normalized_hosts = tuple(host.strip().lower() for host in self.allowed_cimd_hosts)
            if any(not host or contains_control_or_whitespace(host) for host in normalized_hosts):
                raise MCPAuthError("OAuthProxyConfig.allowed_cimd_hosts entries must be valid hostnames")
            msgspec.structs.force_setattr(self, "allowed_cimd_hosts", normalized_hosts)
        if not math.isfinite(self.code_ttl_seconds) or not 0 < self.code_ttl_seconds <= 600:
            raise MCPAuthError("OAuthProxyConfig.code_ttl_seconds must be between 0 and 600 seconds")
        if not math.isfinite(self.access_token_ttl_seconds) or self.access_token_ttl_seconds <= 0:
            raise MCPAuthError("OAuthProxyConfig.access_token_ttl_seconds must be positive")
        if not math.isfinite(self.refresh_token_ttl_seconds) or self.refresh_token_ttl_seconds <= 0:
            raise MCPAuthError("OAuthProxyConfig.refresh_token_ttl_seconds must be positive")
        if not math.isfinite(self.cimd_cache_ttl_seconds) or self.cimd_cache_ttl_seconds < 0:
            raise MCPAuthError("OAuthProxyConfig.cimd_cache_ttl_seconds must be non-negative")
        if self.max_registered_clients < 1 or self.max_pending_transactions < 1 or self.max_active_tokens < 1:
            raise MCPAuthError("OAuthProxyConfig capacities must be positive integers")
        if self.max_cimd_bytes < 256:
            raise MCPAuthError("OAuthProxyConfig.max_cimd_bytes must be at least 256")
        if not self.jwt_algorithm.strip() or self.jwt_algorithm.strip().lower() == "none":
            raise MCPAuthError("OAuthProxyConfig.jwt_algorithm must be a valid non-'none' algorithm")

    def __repr__(self) -> str:
        """Render proxy configuration with secrets and signing keys redacted."""
        return (
            f"OAuthProxyConfig(issuer={self.issuer!r}, "
            f"upstream_authorization_endpoint={self.upstream_authorization_endpoint!r}, "
            f"upstream_token_endpoint={self.upstream_token_endpoint!r}, "
            f"upstream_client_id={self.upstream_client_id!r}, "
            f"upstream_client_secret='***', "
            f"resource={self.resource!r}, "
            f"enable_dcr={self.enable_dcr!r}, "
            f"enable_cimd={self.enable_cimd!r}, "
            f"jwt_signing_key={'***' if self.jwt_signing_key is not None else None!r})"
        )


class OIDCDiscoveryDocument(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Validated subset of an OpenID Connect Discovery 1.0 provider metadata document."""

    issuer: str
    authorization_endpoint: str
    token_endpoint: str
    jwks_uri: str
    userinfo_endpoint: str | None = None
    end_session_endpoint: str | None = None


class OIDCProxyConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Immutable configuration for an OIDC Discovery 1.0 backed ``OIDCProxy``."""

    issuer: str
    oidc_issuer: str
    upstream_client_id: str
    upstream_client_secret: str
    resource: str | None = None
    allowed_redirect_uris: tuple[str, ...] = ()
    default_scopes: tuple[str, ...] = ("openid",)
    upstream_scopes: tuple[str, ...] = ()
    upstream_token_auth_method: _UpstreamAuthMethod = "client_secret_basic"
    upstream_pkce: bool = True
    enable_dcr: bool = True
    enable_cimd: bool = True
    allowed_cimd_hosts: tuple[str, ...] | None = None
    allow_insecure_localhost: bool = False
    code_ttl_seconds: float = 300.0
    access_token_ttl_seconds: float = 3600.0
    refresh_token_ttl_seconds: float = 2_592_000.0
    jwt_signing_key: str | bytes | None = None
    jwt_algorithm: str = "HS256"
    jwt_verification_key: str | bytes | None = None
    max_registered_clients: int = 1024
    max_pending_transactions: int = 4096
    max_active_tokens: int = 16_384
    cimd_cache_ttl_seconds: float = 300.0
    max_cimd_bytes: int = 65_536
    discovery_url: str | None = None
    cache_url: str | None = None

    def __post_init__(self) -> None:
        """Validate public issuer, upstream OIDC issuer, and optional discovery URL."""
        if self.cache_url is not None:
            parse_url_scheme(self.cache_url)
        _validate_endpoint_url(
            self.issuer,
            allow_insecure_localhost=self.allow_insecure_localhost,
            label="OIDCProxyConfig.issuer",
        )
        _validate_endpoint_url(
            self.oidc_issuer,
            allow_insecure_localhost=self.allow_insecure_localhost,
            label="OIDCProxyConfig.oidc_issuer",
        )
        if self.discovery_url is not None:
            _validate_endpoint_url(
                self.discovery_url,
                allow_insecure_localhost=self.allow_insecure_localhost,
                label="OIDCProxyConfig.discovery_url",
            )

    def __repr__(self) -> str:
        """Render OIDC proxy configuration with secrets and signing keys redacted."""
        return (
            f"OIDCProxyConfig(issuer={self.issuer!r}, "
            f"oidc_issuer={self.oidc_issuer!r}, "
            f"upstream_client_id={self.upstream_client_id!r}, "
            f"upstream_client_secret='***', "
            f"resource={self.resource!r}, "
            f"jwt_signing_key={'***' if self.jwt_signing_key is not None else None!r})"
        )

    def resolved_discovery_url(self) -> str:
        """Return the HTTPS OpenID Provider discovery URL for ``oidc_issuer``."""
        if self.discovery_url is not None:
            return self.discovery_url
        return self.oidc_issuer.rstrip("/") + _METADATA_OIDC_PATH

    def to_proxy_config(
        self,
        *,
        authorization_endpoint: str,
        token_endpoint: str,
    ) -> OAuthProxyConfig:
        """Build an ``OAuthProxyConfig`` bound to discovered upstream endpoints."""
        return OAuthProxyConfig(
            issuer=self.issuer,
            upstream_authorization_endpoint=authorization_endpoint,
            upstream_token_endpoint=token_endpoint,
            upstream_client_id=self.upstream_client_id,
            upstream_client_secret=self.upstream_client_secret,
            resource=self.resource,
            allowed_redirect_uris=self.allowed_redirect_uris,
            default_scopes=self.default_scopes,
            upstream_scopes=self.upstream_scopes,
            upstream_token_auth_method=self.upstream_token_auth_method,
            upstream_pkce=self.upstream_pkce,
            enable_dcr=self.enable_dcr,
            enable_cimd=self.enable_cimd,
            allowed_cimd_hosts=self.allowed_cimd_hosts,
            allow_insecure_localhost=self.allow_insecure_localhost,
            code_ttl_seconds=self.code_ttl_seconds,
            access_token_ttl_seconds=self.access_token_ttl_seconds,
            refresh_token_ttl_seconds=self.refresh_token_ttl_seconds,
            jwt_signing_key=self.jwt_signing_key,
            jwt_algorithm=self.jwt_algorithm,
            jwt_verification_key=self.jwt_verification_key,
            max_registered_clients=self.max_registered_clients,
            max_pending_transactions=self.max_pending_transactions,
            max_active_tokens=self.max_active_tokens,
            cimd_cache_ttl_seconds=self.cimd_cache_ttl_seconds,
            max_cimd_bytes=self.max_cimd_bytes,
            cache_url=self.cache_url,
        )


class PKCEAuthorizationRequest(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Client-side Authorization Code + PKCE S256 request bundle."""

    authorization_url: str
    state: str
    code_verifier: str
    code_challenge: str
    redirect_uri: str
    code_challenge_method: Literal["S256"] = PKCE_METHOD_S256
    scopes: tuple[str, ...] = ()

    def __repr__(self) -> str:
        """Render the authorization request with ``code_verifier`` redacted."""
        return (
            f"PKCEAuthorizationRequest(authorization_url={self.authorization_url!r}, "
            f"state={self.state!r}, code_verifier='***', "
            f"code_challenge={self.code_challenge!r}, "
            f"redirect_uri={self.redirect_uri!r}, scopes={self.scopes!r})"
        )


class OAuthTokenSet(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Issued OAuth access and optional refresh token pair with expiry metadata."""

    access_token: str
    token_type: str = "Bearer"
    expires_at: float = 0.0
    refresh_token: str | None = None
    scopes: tuple[str, ...] = ()

    def __repr__(self) -> str:
        """Render token metadata with raw access and refresh token values redacted."""
        return (
            f"OAuthTokenSet(access_token='***', token_type={self.token_type!r}, "
            f"expires_at={self.expires_at!r}, "
            f"refresh_token={'***' if self.refresh_token is not None else None!r}, "
            f"scopes={self.scopes!r})"
        )


class _AuthTransaction(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    client_id: str
    redirect_uri: str
    client_state: str | None
    code_challenge: str
    scopes: tuple[str, ...]
    resource: str | None
    upstream_code_verifier: str | None
    expires_at: float


class _ProxyAuthCode(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    client_id: str
    redirect_uri: str
    code_challenge: str
    scopes: tuple[str, ...]
    resource: str | None
    subject: str
    upstream_access_token: str
    upstream_refresh_token: str | None
    upstream_expires_at: float | None
    expires_at: float


class _AccessTokenRecord(msgspec.Struct, frozen=True, kw_only=True):
    client_id: str
    subject: str
    scopes: tuple[str, ...]
    audience: str
    issued_at: float
    expires_at: float
    upstream_access_token: str


class _RefreshTokenRecord(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    client_id: str
    subject: str
    scopes: tuple[str, ...]
    resource: str | None
    upstream_access_token: str
    upstream_refresh_token: str | None
    upstream_expires_at: float | None
    expires_at: float


def _load_pyjwt() -> Any:
    """Import PyJWT lazily through the optional ``oauth`` extra."""
    return ensure_module("jwt", package="pyjwt", install_package="pyjwt[crypto]")


def _sha256_digest(value: str) -> bytes:
    return hashlib.sha256(value.encode("utf-8")).digest()


def _normalize_scopes(scopes: tuple[str, ...]) -> tuple[str, ...]:
    if any(not _SCOPE_TOKEN_RE.fullmatch(scope) for scope in scopes):
        raise MCPAuthError("Invalid OAuth scope")
    return tuple(dict.fromkeys(scopes))


def _validate_endpoint_url(url: str, *, allow_insecure_localhost: bool, label: str) -> str:
    try:
        return validate_https_url(url, allow_loopback_http=allow_insecure_localhost, label=label)
    except ValueError:
        raise MCPAuthError(f"Invalid OAuth URL for {label}") from None


def _validate_remote_url_host(url: str, *, allow_insecure_localhost: bool, label: str) -> tuple[str, str | None]:
    validated = _validate_endpoint_url(url, allow_insecure_localhost=allow_insecure_localhost, label=label)
    host = (urlsplit(validated).hostname or "").lower()
    if host == "localhost":
        if allow_insecure_localhost:
            return validated, None
        raise MCPAuthError(f"{label} targets a disallowed localhost address")
    if any(host.endswith(suffix) for suffix in _FORBIDDEN_HOST_SUFFIXES):
        raise MCPAuthError(f"{label} targets a disallowed local or internal host")
    literal_ip = parse_literal_ip(host)
    if literal_ip is not None:
        if is_disallowed_ip(literal_ip, allow_loopback=allow_insecure_localhost):
            raise MCPAuthError(f"{label} targets a disallowed private or non-global IP address")
        return validated, None
    return validated, host


def _validate_resolved_ips(
    resolved_ips: Sequence[str],
    *,
    allow_insecure_localhost: bool,
    label: str,
) -> None:
    if not resolved_ips:
        raise MCPAuthError(f"{label} resolved to no IP addresses")
    for raw_ip in resolved_ips:
        try:
            parsed_ip = ipaddress.ip_address(raw_ip)
        except ValueError:
            raise MCPAuthError(f"{label} resolved to an invalid IP address") from None
        if is_disallowed_ip(parsed_ip, allow_loopback=allow_insecure_localhost):
            raise MCPAuthError(f"{label} resolved to a disallowed private or non-global IP address")


async def _assert_safe_remote_url(
    url: str,
    *,
    allow_insecure_localhost: bool,
    dns_resolver: _DnsResolver | None,
    enforce_os_dns: bool,
    native_public_client: bool = False,
    label: str,
) -> str:
    validated, host = _validate_remote_url_host(
        url,
        allow_insecure_localhost=allow_insecure_localhost,
        label=label,
    )
    if host is None:
        return validated

    if dns_resolver is not None:
        try:
            raw_ips = await maybe_await(dns_resolver(host))
        except Exception:
            _logger.debug("DNS resolution failed for OAuth remote URL", exc_info=True)
            raise MCPAuthError(f"{label} DNS resolution failed") from None
        resolved_ips = tuple(raw_ips)
    elif native_public_client:
        return validated
    elif enforce_os_dns:
        try:
            resolved_ips = await run_sync(resolve_os_host_ips, host)
        except OSError:
            raise MCPAuthError(f"{label} DNS resolution failed") from None
    else:
        return validated

    _validate_resolved_ips(
        resolved_ips,
        allow_insecure_localhost=allow_insecure_localhost,
        label=label,
    )
    return validated


def _build_requester(
    client: "AsyncHttpRequester | None",
    *,
    allow_insecure_localhost: bool,
) -> "tuple[AsyncHttpRequester, bool]":
    if client is None:
        policy: Literal["public", "private"] = "private" if allow_insecure_localhost else "public"
        return AsyncHttpClient(follow_redirects=False, address_policy=policy), True
    if isinstance(client, AsyncHttpClient):
        if client.follow_redirects:
            raise MCPAuthError("OAuth proxy requires an HTTP client that does not follow redirects")
        return client, True
    return client, False


def _validate_allowlist_entry(entry: str) -> None:
    if not entry or contains_control_or_whitespace(entry) or "#" in entry:
        raise MCPAuthError("Invalid allowed_redirect_uris entry")
    if _LOOPBACK_WILDCARD_RE.fullmatch(entry):
        return
    _validate_client_redirect_uri(entry)


def _validate_client_redirect_uri(uri: str) -> str:
    if not uri or not uri.isascii() or not uri.isprintable() or contains_control_or_whitespace(uri) or "#" in uri:
        raise MCPAuthError("Invalid OAuth redirect_uri")
    try:
        parsed = urlsplit(uri)
        port = parsed.port
    except ValueError:
        raise MCPAuthError("Invalid OAuth redirect_uri") from None
    scheme = parsed.scheme.lower()
    if not scheme or scheme in _FORBIDDEN_REDIRECT_SCHEMES:
        raise MCPAuthError("Disallowed redirect_uri scheme")
    if parsed.username is not None or parsed.password is not None or (port is not None and port < 1):
        raise MCPAuthError("redirect_uri must not contain userinfo or invalid port")
    if scheme == "https":
        if not parsed.hostname:
            raise MCPAuthError("HTTPS redirect_uri requires a hostname")
        return uri
    if scheme == "http":
        if parsed.hostname not in _LOOPBACK_HOSTS:
            raise MCPAuthError("Plain HTTP redirect_uri is only permitted for loopback hosts")
        return uri
    if not parsed.netloc and not parsed.path:
        raise MCPAuthError("Custom scheme redirect_uri requires a host or path")
    return uri


def _validate_redirect_uri(uri: str, allowlist: tuple[str, ...]) -> str:
    validated = _validate_client_redirect_uri(uri)
    if not allowlist:
        raise MCPAuthError("redirect_uri is not permitted because allowed_redirect_uris is empty")
    if validated in allowlist:
        return validated
    parsed = urlsplit(validated)
    if parsed.scheme == "http" and parsed.hostname in _LOOPBACK_HOSTS and not parsed.query and parsed.port is not None:
        host_token = f"[{parsed.hostname}]" if ":" in parsed.hostname else parsed.hostname
        for entry in allowlist:
            match = _LOOPBACK_WILDCARD_RE.fullmatch(entry)
            if match is not None and match.group(1) == host_token and match.group(2) == parsed.path:
                return validated
    raise MCPAuthError("redirect_uri is not in allowed_redirect_uris")


def _looks_like_cimd_id(client_id: str, *, allow_insecure_localhost: bool) -> bool:
    if client_id.startswith("https://"):
        return True
    return bool(allow_insecure_localhost and client_id.startswith("http://"))


def _parse_single_value_params(raw_query: str) -> dict[str, str]:
    parsed = parse_qs(raw_query, keep_blank_values=True, strict_parsing=False)
    result: dict[str, str] = {}
    for key, values in parsed.items():
        if len(values) != 1:
            raise MCPAuthError(f"Duplicate OAuth parameter: {key}")
        result[key] = values[0]
    return result


def _append_query_params(url: str, params: Mapping[str, str]) -> str:
    parts = urlsplit(url)
    existing = parse_qs(parts.query, keep_blank_values=True)
    pairs: list[tuple[str, str]] = [(k, v) for k, vals in existing.items() for v in vals]
    pairs.extend(params.items())
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(pairs), parts.fragment))


def _format_basic_auth(client_id: str, client_secret: str) -> str:
    pair = f"{quote_plus(client_id)}:{quote_plus(client_secret)}".encode()
    return "Basic " + base64.b64encode(pair).decode("ascii")


def _parse_basic_auth(header_value: str | None) -> tuple[str, str] | None:
    if not header_value:
        return None
    scheme, _, encoded = header_value.partition(" ")
    if scheme.lower() != "basic" or not encoded.strip():
        return None
    try:
        decoded = base64.b64decode(encoded.strip(), validate=True).decode("utf-8")
    except (ValueError, UnicodeDecodeError):
        raise MCPAuthError("Malformed Basic authentication header") from None
    if ":" not in decoded:
        raise MCPAuthError("Malformed Basic authentication header")
    raw_id, raw_secret = decoded.split(":", 1)
    return unquote_plus(raw_id), unquote_plus(raw_secret)


async def _resolve_secret(secret: _SecretValue) -> str:
    if isinstance(secret, str):
        resolved = secret
    else:
        try:
            raw: Any = await maybe_await(secret())
        except Exception:
            _logger.debug("OAuth secret provider callback failed", exc_info=True)
            raise MCPAuthError("OAuth client secret could not be obtained") from None
        if not isinstance(raw, str):
            raise MCPAuthError("OAuth client secret could not be obtained")
        resolved = raw
    if not resolved:
        raise MCPAuthError("OAuth client secret could not be obtained")
    return resolved


def _parse_expires_at(raw_expires_in: Any, now: float) -> float | None:
    if raw_expires_in is None or isinstance(raw_expires_in, bool):
        return None
    if isinstance(raw_expires_in, (int, float)) and math.isfinite(raw_expires_in) and raw_expires_in > 0:
        return now + float(raw_expires_in)
    return None


def _parse_scope_field(raw_scope: Any) -> tuple[str, ...]:
    if isinstance(raw_scope, str):
        parts = tuple(item for item in raw_scope.split() if item)
        return _normalize_scopes(parts) if parts else ()
    if isinstance(raw_scope, (list, tuple)):
        parts = tuple(item for item in raw_scope if isinstance(item, str) and item)
        return _normalize_scopes(parts) if parts else ()
    return ()


def _extract_upstream_subject(document: Mapping[str, Any], fallback_client_id: str) -> str:
    for field in ("sub", "subject", "username"):
        candidate = document.get(field)
        if isinstance(candidate, str) and candidate.strip():
            return candidate.strip()
    return f"client:{fallback_client_id}"


def _matches_audiences(claim_value: Any, expected: tuple[str, ...]) -> bool:
    if isinstance(claim_value, str):
        return claim_value in expected
    if isinstance(claim_value, (list, tuple)):
        return any(isinstance(item, str) and item in expected for item in claim_value)
    return False


def _require_discovered_url(
    document: Mapping[str, Any],
    field: str,
    *,
    allow_insecure_localhost: bool,
) -> str:
    raw = document.get(field)
    if not isinstance(raw, str) or not raw:
        raise MCPAuthError(f"OIDC discovery document omitted {field}")
    return _validate_endpoint_url(
        raw,
        allow_insecure_localhost=allow_insecure_localhost,
        label=f"OIDC {field}",
    )


def _optional_discovered_url(
    document: Mapping[str, Any],
    field: str,
    *,
    allow_insecure_localhost: bool,
) -> str | None:
    raw = document.get(field)
    if raw is None:
        return None
    if not isinstance(raw, str) or not raw:
        raise MCPAuthError(f"OIDC discovery document contains invalid {field}")
    return _validate_endpoint_url(
        raw,
        allow_insecure_localhost=allow_insecure_localhost,
        label=f"OIDC {field}",
    )


def _json_error(status: int, error: str, description: str) -> MCPHttpResponse:
    return MCPHttpResponse(
        status=status,
        headers={"Content-Type": "application/json", "Cache-Control": "no-store", "Pragma": "no-cache"},
        body=encode_json_bytes({"error": error, "error_description": description}),
    )


def _method_not_allowed(allowed: str) -> MCPHttpResponse:
    return MCPHttpResponse(
        status=405,
        headers={"Content-Type": "application/json", "Allow": allowed, "Cache-Control": "no-store"},
        body=encode_json_bytes({"error": "invalid_request", "error_description": "Method not allowed"}),
    )


def _decode_asgi_headers(raw_headers: Any) -> dict[str, str]:
    headers: dict[str, str] = {}
    if isinstance(raw_headers, Mapping):
        for k, v in raw_headers.items():
            headers[str(k).lower()] = str(v)
        return headers
    for pair in raw_headers or ():
        if isinstance(pair, tuple) and len(pair) == 2:
            raw_k, raw_v = pair
            key = raw_k.decode("latin-1") if isinstance(raw_k, (bytes, bytearray)) else str(raw_k)
            val = raw_v.decode("latin-1") if isinstance(raw_v, (bytes, bytearray)) else str(raw_v)
            headers[key.lower()] = val
    return headers


async def _read_asgi_body(receive: Callable[..., Any]) -> bytes:
    chunks: list[bytes] = []
    while True:
        event = await receive()
        if not isinstance(event, Mapping):
            break
        chunk = event.get("body", b"")
        if chunk:
            chunks.append(bytes(chunk))
        if not event.get("more_body", False):
            break
    return b"".join(chunks)


async def _send_asgi_response(send: Callable[..., Any], response: MCPHttpResponse) -> None:
    raw_headers = [(k.encode("latin-1"), v.encode("latin-1")) for k, v in response.headers.items()]
    await send({"type": "http.response.start", "status": response.status, "headers": raw_headers})
    await send({"type": "http.response.body", "body": response.body, "more_body": False})


_LOOP_LOCKS_GUARD = threading.Lock()


def _get_loop_lock(locks: dict[asyncio.AbstractEventLoop, asyncio.Lock]) -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    with _LOOP_LOCKS_GUARD:
        lock = locks.get(loop)
        if lock is None:
            for stale in [known for known in locks if known.is_closed()]:
                locks.pop(stale, None)
            lock = asyncio.Lock()
            locks[loop] = lock
        return lock


async def _handle_asgi_lifespan(receive: Callable[..., Any], send: Callable[..., Any]) -> None:
    while True:
        message = await receive()
        msg_type = message.get("type") if isinstance(message, Mapping) else None
        if msg_type == "lifespan.startup":
            await send({"type": "lifespan.startup.complete"})
        elif msg_type == "lifespan.shutdown":
            await send({"type": "lifespan.shutdown.complete"})
            return
