"""Interactive OAuth 2.1 proxy, OIDC discovery proxy, RFC 7662 introspection, and client PKCE provider."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import ipaddress
import logging
import math
import re
import secrets
import socket
import threading
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal, cast
from urllib.parse import parse_qs, quote_plus, unquote_plus, urlencode, urlsplit, urlunsplit

import anyio
import anyio.to_thread
import msgspec

from vertebra._vertebra import AsyncHttpClient, Request
from vertebra.agent.core._async import maybe_await
from vertebra.agent.mcp.auth import MCPAuthError, OAuthServerMetadata
from vertebra.agent.mcp.models import MCPHttpResponse
from vertebra.framework._router import Route
from vertebra.framework.security import AuthenticatedPrincipal
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.validation import contains_control_or_whitespace, validate_https_url, validate_strict_audiences

if TYPE_CHECKING:
    from vertebra.framework._app import Vertebra
    from vertebra.utils.http_client import AsyncHttpRequester

__all__ = [
    "PKCE_METHOD_S256",
    "IntrospectionTokenVerifier",
    "OAuthPKCETokenProvider",
    "OAuthProxy",
    "OAuthProxyConfig",
    "OAuthTokenSet",
    "OIDCDiscoveryDocument",
    "OIDCProxy",
    "OIDCProxyConfig",
    "PKCEAuthorizationRequest",
    "RegisteredOAuthClient",
    "derive_pkce_challenge",
    "generate_pkce_verifier",
    "verify_pkce_s256",
]

_logger = logging.getLogger(__name__)

PKCE_METHOD_S256: Final[Literal["S256"]] = "S256"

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
_CGNAT_NETWORK: Final[ipaddress.IPv4Network] = ipaddress.IPv4Network("100.64.0.0/10")
_DCR_AUTH_METHODS: Final[frozenset[str]] = frozenset({"none", "client_secret_basic", "client_secret_post"})
_SUPPORTED_GRANT_TYPES: Final[frozenset[str]] = frozenset({"authorization_code", "refresh_token"})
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
    redirect_uris: tuple[str, ...]
    token_endpoint_auth_method: _ClientAuthMethod = "none"
    grant_types: tuple[str, ...] = ("authorization_code", "refresh_token")
    response_types: tuple[str, ...] = ("code",)
    client_name: str = ""
    client_secret_hash: bytes | None = None
    issued_at: float = 0.0
    is_cimd: bool = False
    is_dynamic: bool = False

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

    def __post_init__(self) -> None:
        """Validate endpoints, redirect allowlists, scopes, and numeric bounds."""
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

    def __post_init__(self) -> None:
        """Validate public issuer, upstream OIDC issuer, and optional discovery URL."""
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


class OAuthProxy:
    """Interactive OAuth 2.1 authorization proxy bridging MCP clients to an upstream IdP.

    Exposes RFC 8414 authorization-server metadata, optional RFC 7591 Dynamic Client
    Registration (DCR), Client ID Metadata Document (CIMD) validation, PKCE S256-only
    authorization, upstream code exchange callback, and token issuance/refresh endpoints.
    All raw tokens, authorization codes, and client secrets are redacted in logs and
    ``__repr__``, and upstream/CIMD HTTP requests enforce HTTPS and SSRF guards.
    """

    def __init__(
        self,
        config: OAuthProxyConfig,
        *,
        client: AsyncHttpRequester | None = None,
        dns_resolver: _DnsResolver | None = None,
        clock: Callable[[], float] = time.time,
        preregistered_clients: Sequence[RegisteredOAuthClient] = (),
    ) -> None:
        self._config = config
        self._client, self._uses_native_client = _build_requester(
            client,
            allow_insecure_localhost=config.allow_insecure_localhost,
        )
        self._dns_resolver = dns_resolver
        self._clock = clock
        self._base_path = urlsplit(config.issuer).path.rstrip("/")
        self._metadata_path = f"{_METADATA_SERVER_PATH}{self._base_path}" if self._base_path else _METADATA_SERVER_PATH
        self._lock = threading.Lock()
        self._preregistered_clients: dict[str, RegisteredOAuthClient] = {}
        self._dynamic_clients: dict[str, RegisteredOAuthClient] = {}
        self._cimd_cache: dict[str, tuple[float, RegisteredOAuthClient]] = {}
        self._transactions: dict[bytes, _AuthTransaction] = {}
        self._auth_codes: dict[bytes, _ProxyAuthCode] = {}
        self._access_tokens: dict[bytes, _AccessTokenRecord] = {}
        self._refresh_tokens: dict[bytes, _RefreshTokenRecord] = {}

        for registered in preregistered_clients:
            if not registered.client_id.strip():
                raise MCPAuthError("Preregistered OAuth client requires a non-empty client_id")
            if not registered.redirect_uris:
                raise MCPAuthError("Preregistered OAuth client requires at least one redirect_uri")
            for uri in registered.redirect_uris:
                _validate_redirect_uri(uri, config.allowed_redirect_uris)
            self._preregistered_clients[registered.client_id] = registered

    @property
    def config(self) -> OAuthProxyConfig:
        """Return the active ``OAuthProxyConfig``."""
        return self._config

    @property
    def issuer(self) -> str:
        """Return the public issuer URL of this proxy."""
        return self._config.issuer

    @property
    def authorization_endpoint(self) -> str:
        """Return the public ``/authorize`` endpoint URL."""
        return self._config.issuer.rstrip("/") + "/authorize"

    @property
    def callback_endpoint(self) -> str:
        """Return the public upstream ``/callback`` endpoint URL."""
        return self._config.issuer.rstrip("/") + "/callback"

    @property
    def token_endpoint(self) -> str:
        """Return the public ``/token`` endpoint URL."""
        return self._config.issuer.rstrip("/") + "/token"

    @property
    def registration_endpoint(self) -> str | None:
        """Return the public RFC 7591 ``/register`` URL when DCR is enabled."""
        if not self._config.enable_dcr:
            return None
        return self._config.issuer.rstrip("/") + "/register"

    @property
    def metadata_path(self) -> str:
        """Return the RFC 8414 authorization-server metadata path for this issuer."""
        return self._metadata_path

    def __repr__(self) -> str:
        """Render proxy summary with secrets and token stores redacted."""
        return (
            f"{type(self).__name__}(issuer={self._config.issuer!r}, "
            f"upstream_authorization_endpoint={self._config.upstream_authorization_endpoint!r}, "
            f"upstream_token_endpoint={self._config.upstream_token_endpoint!r})"
        )

    def metadata_document(self) -> dict[str, Any]:
        """Produce the RFC 8414 authorization-server metadata document for this proxy."""
        doc: dict[str, Any] = {
            "issuer": self.issuer,
            "authorization_endpoint": self.authorization_endpoint,
            "token_endpoint": self.token_endpoint,
            "response_types_supported": ["code"],
            "grant_types_supported": ["authorization_code", "refresh_token"],
            "token_endpoint_auth_methods_supported": ["none", "client_secret_post", "client_secret_basic"],
            "code_challenge_methods_supported": [PKCE_METHOD_S256],
        }
        if self.registration_endpoint is not None:
            doc["registration_endpoint"] = self.registration_endpoint
        if self._config.enable_cimd:
            doc["client_id_metadata_document_supported"] = True
        if self._config.default_scopes:
            doc["scopes_supported"] = list(self._config.default_scopes)
        return doc

    def server_metadata(self) -> OAuthServerMetadata:
        """Return an ``OAuthServerMetadata`` struct suitable for ``MCPAuthPolicy``."""
        return OAuthServerMetadata(
            issuer=self.issuer,
            token_endpoint=self.token_endpoint,
            authorization_endpoint=self.authorization_endpoint,
            registration_endpoint=self.registration_endpoint,
            grant_types=("authorization_code", "refresh_token"),
            auth_methods=("none", "client_secret_post", "client_secret_basic"),
            code_challenge_methods_supported=(PKCE_METHOD_S256,),
        )

    def route_paths(self) -> tuple[str, ...]:
        """Return all HTTP paths served by this OAuth proxy."""
        paths = [
            self._metadata_path,
            f"{self._base_path}/authorize",
            f"{self._base_path}/callback",
            f"{self._base_path}/token",
        ]
        if self._config.enable_dcr:
            paths.append(f"{self._base_path}/register")
        if self._metadata_path != _METADATA_SERVER_PATH:
            paths.append(_METADATA_SERVER_PATH)
        return tuple(dict.fromkeys(paths))

    async def resolve_client(self, client_id: str) -> RegisteredOAuthClient:
        """Resolve a preregistered, dynamically registered, or CIMD OAuth client.

        Raises:
            MCPAuthError: When the client cannot be resolved or fails metadata validation.
        """
        if not client_id.strip():
            raise MCPAuthError("Invalid OAuth client_id")
        with self._lock:
            existing = self._preregistered_clients.get(client_id) or self._dynamic_clients.get(client_id)
        if existing is not None:
            return existing
        if self._config.enable_cimd and _looks_like_cimd_id(
            client_id,
            allow_insecure_localhost=self._config.allow_insecure_localhost,
        ):
            return await self.fetch_cimd(client_id)
        raise MCPAuthError("Unknown OAuth client_id")

    async def fetch_cimd(self, client_id: str) -> RegisteredOAuthClient:
        """Fetch and validate a Client ID Metadata Document with HTTPS and SSRF guards.

        Raises:
            MCPAuthError: When the CIMD URL or document violates security or schema rules.
        """
        if not self._config.enable_cimd:
            raise MCPAuthError("Client ID Metadata Documents are disabled")
        await _assert_safe_remote_url(
            client_id,
            allow_insecure_localhost=self._config.allow_insecure_localhost,
            dns_resolver=self._dns_resolver,
            enforce_os_dns=self._uses_native_client,
            label="CIMD client_id",
        )
        parts = urlsplit(client_id)
        if parts.path in ("", "/"):
            raise MCPAuthError("CIMD client_id URL must include a non-root path")
        host = (parts.hostname or "").lower()
        if self._config.allowed_cimd_hosts is not None and host not in self._config.allowed_cimd_hosts:
            raise MCPAuthError("CIMD host is not in allowed_cimd_hosts")

        now = self._clock()
        if self._config.cimd_cache_ttl_seconds > 0:
            with self._lock:
                cached = self._cimd_cache.get(client_id)
                if cached is not None and cached[0] > now:
                    return cached[1]
                self._cimd_cache.pop(client_id, None)

        try:
            response = await self._client.request("GET", client_id, headers={"Accept": "application/json"})
        except Exception:
            _logger.debug("CIMD metadata fetch failed", exc_info=True)
            raise MCPAuthError("Failed to fetch CIMD metadata document") from None
        if response.status != 200 or len(response.content) > self._config.max_cimd_bytes:
            raise MCPAuthError("CIMD metadata endpoint returned an invalid response")
        try:
            document = decode_json(response.content)
        except msgspec.DecodeError:
            raise MCPAuthError("CIMD metadata document is not valid JSON") from None
        if not isinstance(document, Mapping):
            raise MCPAuthError("CIMD metadata document must be a JSON object")
        if document.get("client_id") != client_id:
            raise MCPAuthError("CIMD document client_id does not match the requested URL")

        raw_redirects = document.get("redirect_uris")
        if (
            not isinstance(raw_redirects, list)
            or not raw_redirects
            or any(not isinstance(u, str) for u in raw_redirects)
        ):
            raise MCPAuthError("CIMD document must declare a non-empty redirect_uris list")
        validated_redirects = tuple(
            _validate_redirect_uri(uri, self._config.allowed_redirect_uris) for uri in raw_redirects
        )
        auth_method = document.get("token_endpoint_auth_method", "none")
        if auth_method != "none":
            raise MCPAuthError("CIMD clients must not use symmetric client secrets")
        client_name = document.get("client_name", "")
        if not isinstance(client_name, str):
            client_name = ""

        resolved = RegisteredOAuthClient(
            client_id=client_id,
            redirect_uris=validated_redirects,
            token_endpoint_auth_method="none",
            client_name=client_name,
            issued_at=now,
            is_cimd=True,
        )
        if self._config.cimd_cache_ttl_seconds > 0:
            with self._lock:
                if len(self._cimd_cache) >= self._config.max_registered_clients:
                    del self._cimd_cache[next(iter(self._cimd_cache))]
                self._cimd_cache[client_id] = (now + self._config.cimd_cache_ttl_seconds, resolved)
        return resolved

    def verify_token(self, token: str) -> AuthenticatedPrincipal:
        """Verify a proxy-issued Bearer access token and return its ``AuthenticatedPrincipal``.

        Supports both opaque tokens stored by SHA-256 digest and signed JWTs when
        ``OAuthProxyConfig.jwt_signing_key`` is configured (loading PyJWT lazily via
        the optional ``oauth`` extra).

        Raises:
            MCPAuthError: When the token is unknown, malformed, expired, or invalid.
        """
        if not token or not _BEARER_TOKEN_RE.fullmatch(token):
            raise MCPAuthError("Invalid OAuth proxy access token")
        if self._config.jwt_signing_key is not None:
            return self._verify_jwt_token(token)
        digest = _sha256_digest(token)
        now = self._clock()
        with self._lock:
            record = self._access_tokens.get(digest)
            if record is not None and record.expires_at <= now:
                self._access_tokens.pop(digest, None)
                record = None
        if record is None:
            raise MCPAuthError("Invalid or expired OAuth proxy access token")
        claims: dict[str, Any] = {
            "iss": self.issuer,
            "aud": record.audience,
            "sub": record.subject,
            "iat": int(record.issued_at),
            "exp": int(record.expires_at),
            "client_id": record.client_id,
        }
        if record.scopes:
            claims["scope"] = " ".join(record.scopes)
        return AuthenticatedPrincipal(sub=record.subject, scopes=record.scopes, claims=claims)

    async def handle_request(
        self,
        method: str,
        path: str,
        *,
        query_string: str = "",
        headers: Mapping[str, str] | None = None,
        body: bytes = b"",
    ) -> MCPHttpResponse:
        """Dispatch an HTTP request targeting any OAuth 2.1 proxy route."""
        upper_method = method.upper()
        norm_path = path.rstrip("/") or "/"
        lower_headers = {k.lower(): v for k, v in (headers or {}).items()}
        if norm_path in {self._metadata_path, _METADATA_SERVER_PATH}:
            if upper_method == "GET":
                return MCPHttpResponse(
                    status=200,
                    headers={"Content-Type": "application/json", "Cache-Control": "public, max-age=300"},
                    body=encode_json_bytes(self.metadata_document()),
                )
            if upper_method == "HEAD":
                return MCPHttpResponse(
                    status=200,
                    headers={"Content-Type": "application/json", "Cache-Control": "public, max-age=300"},
                    body=b"",
                )
            return _method_not_allowed("GET, HEAD")

        endpoint = self._match_endpoint(norm_path)
        if endpoint == "register":
            if not self._config.enable_dcr:
                return _json_error(404, "not_found", "Dynamic client registration is disabled")
            if upper_method != "POST":
                return _method_not_allowed("POST")
            return self._handle_register(body)
        if endpoint == "authorize":
            if upper_method != "GET":
                return _method_not_allowed("GET")
            await self._ensure_upstream_ready()
            return await self._handle_authorize(query_string)
        if endpoint == "callback":
            if upper_method != "GET":
                return _method_not_allowed("GET")
            await self._ensure_upstream_ready()
            return await self._handle_callback(query_string)
        if endpoint == "token":
            if upper_method != "POST":
                return _method_not_allowed("POST")
            await self._ensure_upstream_ready()
            return await self._handle_token(lower_headers, body)
        return _json_error(404, "not_found", "Unknown OAuth proxy endpoint")

    async def __call__(
        self,
        scope: Mapping[str, Any],
        receive: Callable[..., Any],
        send: Callable[..., Any],
    ) -> None:
        """Serve OAuth 2.1 proxy endpoints as a standalone ASGI 3.0 application."""
        if scope.get("type") == "lifespan":
            await _handle_asgi_lifespan(receive, send)
            return
        method = str(scope.get("method", "GET")).upper()
        path = str(scope.get("path", "/"))
        raw_query = scope.get("query_string", b"")
        query_string = raw_query.decode("latin-1") if isinstance(raw_query, (bytes, bytearray)) else str(raw_query)
        headers = _decode_asgi_headers(scope.get("headers", ()))
        body = await _read_asgi_body(receive)
        response = await self.handle_request(method, path, query_string=query_string, headers=headers, body=body)
        await _send_asgi_response(send, response)

    def as_asgi(
        self,
        *,
        fallback: Callable[..., Awaitable[None]] | None = None,
    ) -> Callable[..., Awaitable[None]]:
        """Return an ASGI 3.0 callable, optionally delegating non-OAuth paths to ``fallback``."""
        if fallback is None:
            return self
        owned = frozenset(self.route_paths())
        proxy = self

        async def _combined_asgi(
            scope: Mapping[str, Any],
            receive: Callable[..., Any],
            send: Callable[..., Any],
        ) -> None:
            if scope.get("type") == "lifespan":
                await fallback(scope, receive, send)
                return
            path = str(scope.get("path", "/")).rstrip("/") or "/"
            if path in owned or proxy._match_endpoint(path) is not None:
                await proxy(scope, receive, send)
                return
            await fallback(scope, receive, send)

        return _combined_asgi

    def mount(self, app: Vertebra) -> None:
        """Mount all OAuth 2.1 proxy routes onto a native ``Vertebra`` application."""
        proxy = self

        async def _dispatch(request: Request) -> tuple[int, dict[str, str], bytes]:
            headers = {k.lower(): v for k, v in request.headers_dict().items()}
            query = request.query or ""
            resp = await proxy.handle_request(
                request.method,
                request.path,
                query_string=query,
                headers=headers,
                body=bytes(request.body or b""),
            )
            return resp.status, resp.headers, resp.body

        for path in (
            self._metadata_path,
            *(() if self._metadata_path == _METADATA_SERVER_PATH else (_METADATA_SERVER_PATH,)),
        ):
            for method in ("GET", "HEAD"):
                app.add_route(Route(method=method, path=path, handler=_dispatch, preserve_trailing_slash=True))
        app.add_route(
            Route(method="GET", path=f"{self._base_path}/authorize", handler=_dispatch, preserve_trailing_slash=True)
        )
        app.add_route(
            Route(method="GET", path=f"{self._base_path}/callback", handler=_dispatch, preserve_trailing_slash=True)
        )
        app.add_route(
            Route(method="POST", path=f"{self._base_path}/token", handler=_dispatch, preserve_trailing_slash=True)
        )
        if self._config.enable_dcr:
            app.add_route(
                Route(
                    method="POST",
                    path=f"{self._base_path}/register",
                    handler=_dispatch,
                    preserve_trailing_slash=True,
                )
            )

    async def _ensure_upstream_ready(self) -> None:
        return None

    def _match_endpoint(self, norm_path: str) -> Literal["register", "authorize", "callback", "token"] | None:
        prefix = self._base_path
        suffix: str | None = None
        if prefix and norm_path.startswith(prefix + "/"):
            suffix = norm_path[len(prefix) :]
        elif not prefix or norm_path in {"/register", "/authorize", "/callback", "/token"}:
            suffix = norm_path
        if suffix == "/register":
            return "register"
        if suffix == "/authorize":
            return "authorize"
        if suffix == "/callback":
            return "callback"
        if suffix == "/token":
            return "token"
        return None

    def _handle_register(self, body: bytes) -> MCPHttpResponse:
        try:
            payload = decode_json(body)
        except msgspec.DecodeError:
            return _json_error(400, "invalid_client_metadata", "Registration body must be valid JSON")
        if not isinstance(payload, Mapping):
            return _json_error(400, "invalid_client_metadata", "Registration body must be a JSON object")

        raw_redirects = payload.get("redirect_uris")
        if (
            not isinstance(raw_redirects, list)
            or not raw_redirects
            or any(not isinstance(u, str) for u in raw_redirects)
        ):
            return _json_error(400, "invalid_redirect_uri", "redirect_uris must be a non-empty list of strings")
        try:
            validated_redirects = tuple(
                _validate_redirect_uri(uri, self._config.allowed_redirect_uris) for uri in raw_redirects
            )
        except MCPAuthError as exc:
            return _json_error(400, "invalid_redirect_uri", str(exc))

        auth_method = payload.get("token_endpoint_auth_method", "none")
        if not isinstance(auth_method, str) or auth_method not in _DCR_AUTH_METHODS:
            return _json_error(400, "invalid_client_metadata", "Unsupported token_endpoint_auth_method")

        raw_grants = payload.get("grant_types", ["authorization_code", "refresh_token"])
        if (
            not isinstance(raw_grants, list)
            or not raw_grants
            or any(not isinstance(g, str) or g not in _SUPPORTED_GRANT_TYPES for g in raw_grants)
        ):
            return _json_error(400, "invalid_client_metadata", "Unsupported grant_types")

        raw_responses = payload.get("response_types", ["code"])
        if (
            not isinstance(raw_responses, list)
            or not raw_responses
            or any(not isinstance(r, str) or r not in _SUPPORTED_RESPONSE_TYPES for r in raw_responses)
        ):
            return _json_error(400, "invalid_client_metadata", "Unsupported response_types")

        raw_name = payload.get("client_name", "")
        if not isinstance(raw_name, str):
            return _json_error(400, "invalid_client_metadata", "client_name must be a string")

        now = self._clock()
        client_id = f"vtb_cli_{secrets.token_urlsafe(18)}"
        raw_secret: str | None = None
        secret_hash: bytes | None = None
        if auth_method != "none":
            raw_secret = f"vtb_sec_{secrets.token_urlsafe(32)}"
            secret_hash = _sha256_digest(raw_secret)

        record = RegisteredOAuthClient(
            client_id=client_id,
            redirect_uris=validated_redirects,
            token_endpoint_auth_method=cast("_ClientAuthMethod", auth_method),
            grant_types=tuple(dict.fromkeys(raw_grants)),
            response_types=tuple(dict.fromkeys(raw_responses)),
            client_name=raw_name,
            client_secret_hash=secret_hash,
            issued_at=now,
            is_dynamic=True,
        )
        with self._lock:
            if len(self._dynamic_clients) >= self._config.max_registered_clients:
                del self._dynamic_clients[next(iter(self._dynamic_clients))]
            self._dynamic_clients[client_id] = record

        response_body: dict[str, Any] = {
            "client_id": record.client_id,
            "client_id_issued_at": int(record.issued_at),
            "redirect_uris": list(record.redirect_uris),
            "grant_types": list(record.grant_types),
            "response_types": list(record.response_types),
            "token_endpoint_auth_method": record.token_endpoint_auth_method,
        }
        if record.client_name:
            response_body["client_name"] = record.client_name
        if raw_secret is not None:
            response_body["client_secret"] = raw_secret
            response_body["client_secret_expires_at"] = 0
        return MCPHttpResponse(
            status=201,
            headers={"Content-Type": "application/json", "Cache-Control": "no-store", "Pragma": "no-cache"},
            body=encode_json_bytes(response_body),
        )

    async def _handle_authorize(self, query_string: str) -> MCPHttpResponse:
        try:
            params = _parse_single_value_params(query_string)
        except MCPAuthError as exc:
            return _json_error(400, "invalid_request", str(exc))

        client_id = params.get("client_id", "")
        try:
            client = await self.resolve_client(client_id)
        except MCPAuthError as exc:
            return _json_error(400, "invalid_client", str(exc))

        redirect_uri = params.get("redirect_uri", "")
        if not redirect_uri or redirect_uri not in client.redirect_uris:
            return _json_error(400, "invalid_redirect_uri", "redirect_uri is not registered for this client")
        try:
            _validate_redirect_uri(redirect_uri, self._config.allowed_redirect_uris)
        except MCPAuthError as exc:
            return _json_error(400, "invalid_redirect_uri", str(exc))

        if params.get("response_type") != "code":
            return _json_error(400, "unsupported_response_type", "Only response_type=code is supported")

        code_challenge_method = params.get("code_challenge_method", "")
        code_challenge = params.get("code_challenge", "")
        if code_challenge_method != PKCE_METHOD_S256:
            return _json_error(400, "invalid_request", "PKCE code_challenge_method must be S256")
        if not _PKCE_CHALLENGE_RE.fullmatch(code_challenge):
            return _json_error(400, "invalid_request", "Invalid or missing PKCE code_challenge")

        raw_scope = params.get("scope", "")
        try:
            requested_scopes = _normalize_scopes(tuple(raw_scope.split())) if raw_scope else self._config.default_scopes
        except MCPAuthError as exc:
            return _json_error(400, "invalid_scope", str(exc))

        resource = params.get("resource") or self._config.resource
        if resource is not None:
            try:
                _validate_endpoint_url(
                    resource,
                    allow_insecure_localhost=self._config.allow_insecure_localhost,
                    label="resource",
                )
            except MCPAuthError:
                return _json_error(400, "invalid_target", "Invalid OAuth resource indicator")
            if self._config.resource is not None and resource != self._config.resource:
                return _json_error(400, "invalid_target", "Requested resource does not match configured MCP resource")

        try:
            await _assert_safe_remote_url(
                self._config.upstream_authorization_endpoint,
                allow_insecure_localhost=self._config.allow_insecure_localhost,
                dns_resolver=self._dns_resolver,
                enforce_os_dns=self._uses_native_client,
                label="upstream_authorization_endpoint",
            )
        except MCPAuthError as exc:
            return _json_error(400, "server_error", str(exc))

        now = self._clock()
        upstream_state = secrets.token_urlsafe(32)
        upstream_verifier = generate_pkce_verifier() if self._config.upstream_pkce else None
        tx = _AuthTransaction(
            client_id=client.client_id,
            redirect_uri=redirect_uri,
            client_state=params.get("state"),
            code_challenge=code_challenge,
            scopes=requested_scopes,
            resource=resource,
            upstream_code_verifier=upstream_verifier,
            expires_at=now + self._config.code_ttl_seconds,
        )
        with self._lock:
            self._prune_expired(self._transactions, now)
            if len(self._transactions) >= self._config.max_pending_transactions:
                del self._transactions[next(iter(self._transactions))]
            self._transactions[_sha256_digest(upstream_state)] = tx

        upstream_params: dict[str, str] = {
            "response_type": "code",
            "client_id": self._config.upstream_client_id,
            "redirect_uri": self.callback_endpoint,
            "state": upstream_state,
        }
        effective_upstream_scopes = self._config.upstream_scopes or requested_scopes
        if effective_upstream_scopes:
            upstream_params["scope"] = " ".join(effective_upstream_scopes)
        if upstream_verifier is not None:
            upstream_params["code_challenge"] = derive_pkce_challenge(upstream_verifier)
            upstream_params["code_challenge_method"] = PKCE_METHOD_S256

        redirect_url = _append_query_params(self._config.upstream_authorization_endpoint, upstream_params)
        return MCPHttpResponse(
            status=302,
            headers={"Location": redirect_url, "Cache-Control": "no-store", "Pragma": "no-cache"},
            body=b"",
        )

    async def _handle_callback(self, query_string: str) -> MCPHttpResponse:
        try:
            params = _parse_single_value_params(query_string)
        except MCPAuthError as exc:
            return _json_error(400, "invalid_request", str(exc))

        state = params.get("state", "")
        if not state:
            return _json_error(400, "invalid_request", "Missing OAuth state parameter")
        now = self._clock()
        with self._lock:
            tx = self._transactions.pop(_sha256_digest(state), None)
        if tx is None or tx.expires_at <= now:
            return _json_error(400, "invalid_request", "Invalid or expired OAuth state")

        upstream_error = params.get("error")
        if upstream_error:
            safe_error = upstream_error if _ERROR_TOKEN_RE.fullmatch(upstream_error) else "server_error"
            error_params: dict[str, str] = {"error": safe_error}
            if tx.client_state is not None:
                error_params["state"] = tx.client_state
            return MCPHttpResponse(
                status=302,
                headers={
                    "Location": _append_query_params(tx.redirect_uri, error_params),
                    "Cache-Control": "no-store",
                    "Pragma": "no-cache",
                },
                body=b"",
            )

        upstream_code = params.get("code", "")
        if not upstream_code:
            return _json_error(400, "invalid_request", "Missing upstream authorization code")

        token_form: dict[str, str] = {
            "grant_type": "authorization_code",
            "code": upstream_code,
            "redirect_uri": self.callback_endpoint,
        }
        if tx.upstream_code_verifier is not None:
            token_form["code_verifier"] = tx.upstream_code_verifier

        try:
            upstream_doc = await self._post_upstream_token(token_form)
        except MCPAuthError:
            return _json_error(502, "server_error", "Upstream OAuth token exchange failed")

        upstream_access = upstream_doc.get("access_token")
        if not isinstance(upstream_access, str) or not upstream_access:
            return _json_error(502, "server_error", "Upstream OAuth response omitted access_token")
        raw_refresh = upstream_doc.get("refresh_token")
        upstream_refresh = raw_refresh if isinstance(raw_refresh, str) and raw_refresh else None
        upstream_expires_at = _parse_expires_at(upstream_doc.get("expires_in"), now)
        granted_scopes = _parse_scope_field(upstream_doc.get("scope")) or tx.scopes
        subject = _extract_upstream_subject(upstream_doc, tx.client_id)

        proxy_code = secrets.token_urlsafe(32)
        code_record = _ProxyAuthCode(
            client_id=tx.client_id,
            redirect_uri=tx.redirect_uri,
            code_challenge=tx.code_challenge,
            scopes=granted_scopes,
            resource=tx.resource,
            subject=subject,
            upstream_access_token=upstream_access,
            upstream_refresh_token=upstream_refresh,
            upstream_expires_at=upstream_expires_at,
            expires_at=now + self._config.code_ttl_seconds,
        )
        with self._lock:
            self._prune_expired(self._auth_codes, now)
            if len(self._auth_codes) >= self._config.max_pending_transactions:
                del self._auth_codes[next(iter(self._auth_codes))]
            self._auth_codes[_sha256_digest(proxy_code)] = code_record

        redirect_params: dict[str, str] = {"code": proxy_code}
        if tx.client_state is not None:
            redirect_params["state"] = tx.client_state
        return MCPHttpResponse(
            status=302,
            headers={
                "Location": _append_query_params(tx.redirect_uri, redirect_params),
                "Cache-Control": "no-store",
                "Pragma": "no-cache",
            },
            body=b"",
        )

    async def _handle_token(self, headers: Mapping[str, str], body: bytes) -> MCPHttpResponse:
        try:
            form = _parse_single_value_params(body.decode("utf-8"))
        except (UnicodeDecodeError, MCPAuthError):
            return _json_error(400, "invalid_request", "Token request body must be valid form-encoded parameters")

        grant_type = form.get("grant_type", "")
        if grant_type == "authorization_code":
            return await self._exchange_authorization_code(headers, form)
        if grant_type == "refresh_token":
            return await self._exchange_refresh_token(headers, form)
        return _json_error(400, "unsupported_grant_type", "Unsupported OAuth grant_type")

    async def _exchange_authorization_code(
        self,
        headers: Mapping[str, str],
        form: Mapping[str, str],
    ) -> MCPHttpResponse:
        code = form.get("code", "")
        redirect_uri = form.get("redirect_uri", "")
        code_verifier = form.get("code_verifier", "")
        if not code or not redirect_uri or not code_verifier:
            return _json_error(400, "invalid_request", "Missing required code, redirect_uri, or code_verifier")

        now = self._clock()
        with self._lock:
            record = self._auth_codes.pop(_sha256_digest(code), None)
        if record is None or record.expires_at <= now:
            return _json_error(400, "invalid_grant", "Invalid or expired authorization code")

        try:
            client = await self._authenticate_token_client(headers, form, expected_client_id=record.client_id)
        except MCPAuthError as exc:
            return _json_error(401, "invalid_client", str(exc))

        if not hmac.compare_digest(redirect_uri, record.redirect_uri):
            return _json_error(400, "invalid_grant", "redirect_uri does not match authorization request")
        if not verify_pkce_s256(code_verifier, record.code_challenge):
            return _json_error(400, "invalid_grant", "PKCE S256 verification failed")

        return self._issue_proxy_tokens(
            client_id=client.client_id,
            subject=record.subject,
            scopes=record.scopes,
            resource=record.resource,
            upstream_access_token=record.upstream_access_token,
            upstream_refresh_token=record.upstream_refresh_token,
            upstream_expires_at=record.upstream_expires_at,
            now=now,
        )

    async def _exchange_refresh_token(
        self,
        headers: Mapping[str, str],
        form: Mapping[str, str],
    ) -> MCPHttpResponse:
        raw_refresh = form.get("refresh_token", "")
        if not raw_refresh:
            return _json_error(400, "invalid_request", "Missing refresh_token")

        now = self._clock()
        with self._lock:
            record = self._refresh_tokens.pop(_sha256_digest(raw_refresh), None)
        if record is None or record.expires_at <= now:
            return _json_error(400, "invalid_grant", "Invalid or expired refresh_token")

        try:
            client = await self._authenticate_token_client(headers, form, expected_client_id=record.client_id)
        except MCPAuthError as exc:
            return _json_error(401, "invalid_client", str(exc))

        raw_scope = form.get("scope", "")
        granted_scopes = record.scopes
        if raw_scope:
            try:
                requested = _normalize_scopes(tuple(raw_scope.split()))
            except MCPAuthError as exc:
                return _json_error(400, "invalid_scope", str(exc))
            if not set(requested).issubset(record.scopes):
                return _json_error(400, "invalid_scope", "Requested scope exceeds originally granted scopes")
            granted_scopes = requested

        upstream_access = record.upstream_access_token
        upstream_refresh = record.upstream_refresh_token
        upstream_expires_at = record.upstream_expires_at
        if upstream_refresh is not None and upstream_expires_at is not None and upstream_expires_at <= now:
            refresh_form: dict[str, str] = {
                "grant_type": "refresh_token",
                "refresh_token": upstream_refresh,
            }
            try:
                refreshed_doc = await self._post_upstream_token(refresh_form)
            except MCPAuthError:
                return _json_error(400, "invalid_grant", "Upstream refresh token exchange failed")
            new_upstream_access = refreshed_doc.get("access_token")
            if not isinstance(new_upstream_access, str) or not new_upstream_access:
                return _json_error(400, "invalid_grant", "Upstream refresh omitted access_token")
            upstream_access = new_upstream_access
            new_upstream_refresh = refreshed_doc.get("refresh_token")
            if isinstance(new_upstream_refresh, str) and new_upstream_refresh:
                upstream_refresh = new_upstream_refresh
            upstream_expires_at = _parse_expires_at(refreshed_doc.get("expires_in"), now)

        return self._issue_proxy_tokens(
            client_id=client.client_id,
            subject=record.subject,
            scopes=granted_scopes,
            resource=record.resource,
            upstream_access_token=upstream_access,
            upstream_refresh_token=upstream_refresh,
            upstream_expires_at=upstream_expires_at,
            now=now,
        )

    async def _authenticate_token_client(
        self,
        headers: Mapping[str, str],
        form: Mapping[str, str],
        *,
        expected_client_id: str,
    ) -> RegisteredOAuthClient:
        basic_creds = _parse_basic_auth(headers.get("authorization"))
        form_client_id = form.get("client_id")
        form_secret = form.get("client_secret")
        if basic_creds is not None and (form_client_id is not None or form_secret is not None):
            raise MCPAuthError("Client must not supply multiple authentication mechanisms")
        client_secret: str | None
        if basic_creds is not None:
            client_id, client_secret = basic_creds
            used_method: _ClientAuthMethod = "client_secret_basic"
        else:
            client_id = form_client_id or ""
            client_secret = form_secret
            used_method = "client_secret_post" if client_secret is not None else "none"
        if not client_id or not hmac.compare_digest(client_id, expected_client_id):
            raise MCPAuthError("OAuth client_id mismatch")
        client = await self.resolve_client(client_id)
        if client.token_endpoint_auth_method == "none":
            if client_secret is not None:
                raise MCPAuthError("Public OAuth client must not send a client_secret")
            return client
        if used_method != client.token_endpoint_auth_method or not client_secret or client.client_secret_hash is None:
            raise MCPAuthError("Invalid OAuth client credentials")
        if not hmac.compare_digest(_sha256_digest(client_secret), client.client_secret_hash):
            raise MCPAuthError("Invalid OAuth client credentials")
        return client

    def _issue_proxy_tokens(
        self,
        *,
        client_id: str,
        subject: str,
        scopes: tuple[str, ...],
        resource: str | None,
        upstream_access_token: str,
        upstream_refresh_token: str | None,
        upstream_expires_at: float | None,
        now: float,
    ) -> MCPHttpResponse:
        audience = resource or self._config.resource or self.issuer
        ttl = self._config.access_token_ttl_seconds
        if upstream_expires_at is not None:
            remaining = upstream_expires_at - now
            if remaining > 0:
                ttl = min(ttl, remaining)
        expires_at = now + ttl
        if self._config.jwt_signing_key is not None:
            access_token = self._sign_jwt_token(
                client_id=client_id,
                subject=subject,
                scopes=scopes,
                audience=audience,
                issued_at=now,
                expires_at=expires_at,
            )
        else:
            access_token = f"vtb_at_{secrets.token_urlsafe(32)}"
            access_record = _AccessTokenRecord(
                client_id=client_id,
                subject=subject,
                scopes=scopes,
                audience=audience,
                issued_at=now,
                expires_at=expires_at,
                upstream_access_token=upstream_access_token,
            )
            with self._lock:
                self._prune_expired(self._access_tokens, now)
                if len(self._access_tokens) >= self._config.max_active_tokens:
                    del self._access_tokens[next(iter(self._access_tokens))]
                self._access_tokens[_sha256_digest(access_token)] = access_record

        refresh_token = f"vtb_rt_{secrets.token_urlsafe(32)}"
        refresh_record = _RefreshTokenRecord(
            client_id=client_id,
            subject=subject,
            scopes=scopes,
            resource=resource,
            upstream_access_token=upstream_access_token,
            upstream_refresh_token=upstream_refresh_token,
            upstream_expires_at=upstream_expires_at,
            expires_at=now + self._config.refresh_token_ttl_seconds,
        )
        with self._lock:
            self._prune_expired(self._refresh_tokens, now)
            if len(self._refresh_tokens) >= self._config.max_active_tokens:
                del self._refresh_tokens[next(iter(self._refresh_tokens))]
            self._refresh_tokens[_sha256_digest(refresh_token)] = refresh_record

        payload: dict[str, Any] = {
            "access_token": access_token,
            "token_type": "Bearer",
            "expires_in": max(1, int(ttl)),
            "refresh_token": refresh_token,
        }
        if scopes:
            payload["scope"] = " ".join(scopes)
        return MCPHttpResponse(
            status=200,
            headers={"Content-Type": "application/json", "Cache-Control": "no-store", "Pragma": "no-cache"},
            body=encode_json_bytes(payload),
        )

    def _sign_jwt_token(
        self,
        *,
        client_id: str,
        subject: str,
        scopes: tuple[str, ...],
        audience: str,
        issued_at: float,
        expires_at: float,
    ) -> str:
        jwt_mod = _load_pyjwt()
        claims: dict[str, Any] = {
            "iss": self.issuer,
            "sub": subject,
            "aud": audience,
            "iat": int(issued_at),
            "exp": int(expires_at),
            "jti": secrets.token_urlsafe(16),
            "client_id": client_id,
        }
        if scopes:
            claims["scope"] = " ".join(scopes)
        encoded = jwt_mod.encode(claims, self._config.jwt_signing_key, algorithm=self._config.jwt_algorithm)
        return encoded.decode("ascii") if isinstance(encoded, bytes) else str(encoded)

    def _verify_jwt_token(self, token: str) -> AuthenticatedPrincipal:
        jwt_mod = _load_pyjwt()
        verify_key = (
            self._config.jwt_verification_key
            if self._config.jwt_verification_key is not None
            else self._config.jwt_signing_key
        )
        try:
            claims = jwt_mod.decode(
                token,
                verify_key,
                algorithms=[self._config.jwt_algorithm],
                options={
                    "verify_signature": True,
                    "verify_exp": False,
                    "verify_nbf": False,
                    "verify_iat": False,
                    "verify_iss": False,
                    "verify_aud": False,
                },
            )
        except Exception:
            _logger.debug("OAuth proxy JWT verification failed", exc_info=True)
            raise MCPAuthError("Invalid OAuth proxy access token") from None
        if not isinstance(claims, Mapping):
            raise MCPAuthError("Invalid OAuth proxy access token")
        now = self._clock()
        exp = claims.get("exp")
        if isinstance(exp, bool) or not isinstance(exp, (int, float)) or not math.isfinite(exp) or exp <= now:
            raise MCPAuthError("OAuth proxy access token is expired")
        nbf = claims.get("nbf")
        if nbf is not None and (
            isinstance(nbf, bool) or not isinstance(nbf, (int, float)) or not math.isfinite(nbf) or nbf > now
        ):
            raise MCPAuthError("OAuth proxy access token is not yet valid")
        if claims.get("iss") != self.issuer:
            raise MCPAuthError("OAuth proxy access token issuer mismatch")
        expected_aud = self._config.resource or self.issuer
        if not _matches_audiences(claims.get("aud"), (expected_aud,)):
            raise MCPAuthError("OAuth proxy access token audience mismatch")
        sub = claims.get("sub")
        if not isinstance(sub, str) or not sub.strip():
            raise MCPAuthError("OAuth proxy access token lacks a valid subject")
        scopes = _parse_scope_field(claims.get("scope"))
        return AuthenticatedPrincipal(sub=sub, scopes=scopes, claims=dict(claims))

    async def _post_upstream_token(self, data: dict[str, str]) -> Mapping[str, Any]:
        endpoint = self._config.upstream_token_endpoint
        await _assert_safe_remote_url(
            endpoint,
            allow_insecure_localhost=self._config.allow_insecure_localhost,
            dns_resolver=self._dns_resolver,
            enforce_os_dns=self._uses_native_client,
            label="upstream_token_endpoint",
        )
        headers: dict[str, str] = {
            "Accept": "application/json",
            "Content-Type": "application/x-www-form-urlencoded",
        }
        form = dict(data)
        if self._config.upstream_token_auth_method == "client_secret_basic":
            headers["Authorization"] = _format_basic_auth(
                self._config.upstream_client_id,
                self._config.upstream_client_secret,
            )
        else:
            form["client_id"] = self._config.upstream_client_id
            form["client_secret"] = self._config.upstream_client_secret
        try:
            response = await self._client.request("POST", endpoint, headers=headers, body=urlencode(form).encode())
        except Exception:
            _logger.debug("Upstream OAuth token request failed", exc_info=True)
            raise MCPAuthError("Upstream OAuth token request failed") from None
        if response.status != 200:
            raise MCPAuthError("Upstream OAuth token endpoint rejected request")
        try:
            document = decode_json(response.content)
        except msgspec.DecodeError:
            raise MCPAuthError("Upstream OAuth token endpoint returned invalid JSON") from None
        if not isinstance(document, Mapping):
            raise MCPAuthError("Upstream OAuth token endpoint returned invalid payload")
        return document

    @staticmethod
    def _prune_expired(store: dict[bytes, Any], now: float) -> None:
        expired = [key for key, item in store.items() if item.expires_at <= now]
        for key in expired:
            store.pop(key, None)


class OIDCProxy(OAuthProxy):
    """OAuth 2.1 proxy that discovers upstream OIDC endpoints from ``/.well-known/openid-configuration``."""

    def __init__(
        self,
        config: OIDCProxyConfig,
        *,
        client: AsyncHttpRequester | None = None,
        dns_resolver: _DnsResolver | None = None,
        clock: Callable[[], float] = time.time,
        preregistered_clients: Sequence[RegisteredOAuthClient] = (),
    ) -> None:
        placeholder = config.to_proxy_config(
            authorization_endpoint=config.oidc_issuer.rstrip("/") + "/authorize",
            token_endpoint=config.oidc_issuer.rstrip("/") + "/token",
        )
        super().__init__(
            placeholder,
            client=client,
            dns_resolver=dns_resolver,
            clock=clock,
            preregistered_clients=preregistered_clients,
        )
        self._oidc_config = config
        self._discovered: OIDCDiscoveryDocument | None = None
        self._discovery_locks: dict[asyncio.AbstractEventLoop, anyio.Lock] = {}

    @property
    def oidc_config(self) -> OIDCProxyConfig:
        """Return the active ``OIDCProxyConfig``."""
        return self._oidc_config

    @property
    def discovered_metadata(self) -> OIDCDiscoveryDocument | None:
        """Return the validated OIDC discovery document once discovered, or ``None``."""
        return self._discovered

    @property
    def jwks_uri(self) -> str | None:
        """Return the discovered upstream ``jwks_uri``, or ``None`` before discovery."""
        return self._discovered.jwks_uri if self._discovered is not None else None

    def __repr__(self) -> str:
        """Render OIDC proxy summary with secrets redacted."""
        return (
            f"OIDCProxy(issuer={self._oidc_config.issuer!r}, "
            f"oidc_issuer={self._oidc_config.oidc_issuer!r}, "
            f"discovered={self._discovered is not None!r})"
        )

    @classmethod
    async def from_discovery(
        cls,
        config: OIDCProxyConfig,
        *,
        client: AsyncHttpRequester | None = None,
        dns_resolver: _DnsResolver | None = None,
        clock: Callable[[], float] = time.time,
        preregistered_clients: Sequence[RegisteredOAuthClient] = (),
    ) -> OIDCProxy:
        """Construct an ``OIDCProxy`` and immediately run OIDC Discovery 1.0."""
        proxy = cls(
            config,
            client=client,
            dns_resolver=dns_resolver,
            clock=clock,
            preregistered_clients=preregistered_clients,
        )
        await proxy.discover()
        return proxy

    async def discover(self, *, force: bool = False) -> OIDCDiscoveryDocument:
        """Fetch and validate ``{oidc_issuer}/.well-known/openid-configuration``.

        Enforces HTTPS, SSRF guards, exact OIDC Discovery 1.0 issuer equality, and valid
        HTTPS ``authorization_endpoint``, ``token_endpoint``, and ``jwks_uri`` fields.

        Raises:
            MCPAuthError: When discovery fails or the returned document violates OIDC rules.
        """
        if self._discovered is not None and not force:
            return self._discovered
        async with self._discovery_lock():
            if self._discovered is not None and not force:
                return self._discovered
            discovery_url = self._oidc_config.resolved_discovery_url()
            await _assert_safe_remote_url(
                discovery_url,
                allow_insecure_localhost=self._oidc_config.allow_insecure_localhost,
                dns_resolver=self._dns_resolver,
                enforce_os_dns=self._uses_native_client,
                label="OIDC discovery URL",
            )
            try:
                response = await self._client.request("GET", discovery_url, headers={"Accept": "application/json"})
            except Exception:
                _logger.debug("OIDC discovery fetch failed", exc_info=True)
                raise MCPAuthError("OIDC discovery endpoint request failed") from None
            if response.status != 200:
                raise MCPAuthError("OIDC discovery endpoint returned an invalid status")
            try:
                raw_doc = decode_json(response.content)
            except msgspec.DecodeError:
                raise MCPAuthError("OIDC discovery document is not valid JSON") from None
            if not isinstance(raw_doc, Mapping):
                raise MCPAuthError("OIDC discovery document must be a JSON object")
            if raw_doc.get("issuer") != self._oidc_config.oidc_issuer:
                raise MCPAuthError("OIDC discovery issuer does not match configured oidc_issuer")

            auth_ep = _require_discovered_url(
                raw_doc,
                "authorization_endpoint",
                allow_insecure_localhost=self._oidc_config.allow_insecure_localhost,
            )
            token_ep = _require_discovered_url(
                raw_doc,
                "token_endpoint",
                allow_insecure_localhost=self._oidc_config.allow_insecure_localhost,
            )
            jwks_uri = _require_discovered_url(
                raw_doc,
                "jwks_uri",
                allow_insecure_localhost=self._oidc_config.allow_insecure_localhost,
            )
            for label, endpoint_url in (
                ("authorization_endpoint", auth_ep),
                ("token_endpoint", token_ep),
                ("jwks_uri", jwks_uri),
            ):
                await _assert_safe_remote_url(
                    endpoint_url,
                    allow_insecure_localhost=self._oidc_config.allow_insecure_localhost,
                    dns_resolver=self._dns_resolver,
                    enforce_os_dns=self._uses_native_client,
                    label=f"OIDC {label}",
                )

            userinfo_ep = _optional_discovered_url(
                raw_doc,
                "userinfo_endpoint",
                allow_insecure_localhost=self._oidc_config.allow_insecure_localhost,
            )
            end_session_ep = _optional_discovered_url(
                raw_doc,
                "end_session_endpoint",
                allow_insecure_localhost=self._oidc_config.allow_insecure_localhost,
            )
            doc = OIDCDiscoveryDocument(
                issuer=self._oidc_config.oidc_issuer,
                authorization_endpoint=auth_ep,
                token_endpoint=token_ep,
                jwks_uri=jwks_uri,
                userinfo_endpoint=userinfo_ep,
                end_session_endpoint=end_session_ep,
            )
            self._config = self._oidc_config.to_proxy_config(
                authorization_endpoint=doc.authorization_endpoint,
                token_endpoint=doc.token_endpoint,
            )
            self._discovered = doc
            return doc

    async def _ensure_upstream_ready(self) -> None:
        if self._discovered is None:
            await self.discover()

    def _discovery_lock(self) -> anyio.Lock:
        loop = asyncio.get_running_loop()
        lock = self._discovery_locks.get(loop)
        if lock is None:
            for stale in [known for known in list(self._discovery_locks) if known.is_closed()]:
                self._discovery_locks.pop(stale, None)
            lock = self._discovery_locks.setdefault(loop, anyio.Lock())
        return lock


class IntrospectionTokenVerifier:
    """RFC 7662 opaque token verifier with bounded SHA-256 TTL caching.

    Active introspection results are cached under the SHA-256 digest of the raw token
    for ``min(ttl_seconds, exp - now)`` seconds; raw tokens and client secrets are
    never retained in cache keys, logs, or ``__repr__``.
    """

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
        client: AsyncHttpRequester | None = None,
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
        client: AsyncHttpRequester | None = None,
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
        self._dns_resolver = dns_resolver
        self._refresh_leeway = float(refresh_leeway_seconds)
        self._clock = clock
        self._pending: dict[str, PKCEAuthorizationRequest] = {}
        self._token_set: OAuthTokenSet | None = None
        self._locks: dict[asyncio.AbstractEventLoop, anyio.Lock] = {}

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
        async with self._loop_lock():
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

    def _loop_lock(self) -> anyio.Lock:
        loop = asyncio.get_running_loop()
        lock = self._locks.get(loop)
        if lock is None:
            for stale in [known for known in list(self._locks) if known.is_closed()]:
                self._locks.pop(stale, None)
            lock = self._locks.setdefault(loop, anyio.Lock())
        return lock


def _load_pyjwt() -> Any:
    """Import PyJWT lazily through the optional ``oauth`` extra."""
    return ensure_module("jwt", package="pyjwt", extra="oauth")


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


def _is_disallowed_ip(
    addr: ipaddress.IPv4Address | ipaddress.IPv6Address,
    *,
    allow_loopback: bool,
) -> bool:
    resolved: ipaddress.IPv4Address | ipaddress.IPv6Address = addr
    if isinstance(resolved, ipaddress.IPv6Address) and resolved.ipv4_mapped is not None:
        resolved = resolved.ipv4_mapped
    if allow_loopback and resolved.is_loopback:
        return False
    if isinstance(resolved, ipaddress.IPv4Address) and resolved in _CGNAT_NETWORK:
        return True
    return bool(
        resolved.is_private
        or resolved.is_loopback
        or resolved.is_link_local
        or resolved.is_multicast
        or resolved.is_reserved
        or resolved.is_unspecified
        or not resolved.is_global
    )


def _resolve_os_host_ips(host: str) -> tuple[str, ...]:
    infos = socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)
    return tuple(dict.fromkeys(str(info[4][0]) for info in infos))


async def _assert_safe_remote_url(
    url: str,
    *,
    allow_insecure_localhost: bool,
    dns_resolver: _DnsResolver | None,
    enforce_os_dns: bool,
    label: str,
) -> str:
    validated = _validate_endpoint_url(url, allow_insecure_localhost=allow_insecure_localhost, label=label)
    host = (urlsplit(validated).hostname or "").lower()
    if host == "localhost":
        if allow_insecure_localhost:
            return validated
        raise MCPAuthError(f"{label} targets a disallowed localhost address")
    if any(host.endswith(suffix) for suffix in _FORBIDDEN_HOST_SUFFIXES):
        raise MCPAuthError(f"{label} targets a disallowed local or internal host")
    try:
        literal_ip = ipaddress.ip_address(host)
    except ValueError:
        literal_ip = None
    if literal_ip is not None:
        if _is_disallowed_ip(literal_ip, allow_loopback=allow_insecure_localhost):
            raise MCPAuthError(f"{label} targets a disallowed private or non-global IP address")
        return validated

    if dns_resolver is not None:
        try:
            raw_ips = await maybe_await(dns_resolver(host))
        except Exception:
            _logger.debug("DNS resolution failed for OAuth remote URL", exc_info=True)
            raise MCPAuthError(f"{label} DNS resolution failed") from None
        resolved_ips = tuple(raw_ips)
    elif enforce_os_dns:
        try:
            resolved_ips = await anyio.to_thread.run_sync(_resolve_os_host_ips, host)
        except OSError:
            raise MCPAuthError(f"{label} DNS resolution failed") from None
    else:
        return validated

    if not resolved_ips:
        raise MCPAuthError(f"{label} resolved to no IP addresses")
    for raw_ip in resolved_ips:
        try:
            parsed_ip = ipaddress.ip_address(raw_ip)
        except ValueError:
            raise MCPAuthError(f"{label} resolved to an invalid IP address") from None
        if _is_disallowed_ip(parsed_ip, allow_loopback=allow_insecure_localhost):
            raise MCPAuthError(f"{label} resolved to a disallowed private or non-global IP address")
    return validated


def _build_requester(
    client: AsyncHttpRequester | None,
    *,
    allow_insecure_localhost: bool,
) -> tuple[AsyncHttpRequester, bool]:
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


async def _handle_asgi_lifespan(receive: Callable[..., Any], send: Callable[..., Any]) -> None:
    while True:
        message = await receive()
        msg_type = message.get("type") if isinstance(message, Mapping) else None
        if msg_type == "lifespan.startup":
            await send({"type": "lifespan.startup.complete"})
        elif msg_type == "lifespan.shutdown":
            await send({"type": "lifespan.shutdown.complete"})
            return
