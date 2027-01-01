"""OAuth authorization proxy and ASGI endpoints."""

import asyncio
import contextlib
import functools
import hmac
import logging
import math
import secrets
import threading
import time
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal, cast
from urllib.parse import urlencode, urlsplit

import msgspec

from vertebra._vertebra import AsyncHttpClient, Request
from vertebra.agent.core.stream_host import handle_asgi_lifespan, read_asgi_body
from vertebra.agent.core.validation import require_positive_int
from vertebra.agent.mcp.auth import MCPAuthError, OAuthServerMetadata
from vertebra.agent.mcp.models import MCPHttpResponse
from vertebra.agent.mcp.oauth_proxy.models import (
    BEARER_TOKEN_RE,
    DCR_AUTH_METHODS,
    ERROR_TOKEN_RE,
    METADATA_SERVER_PATH,
    PKCE_CHALLENGE_RE,
    PKCE_METHOD_S256,
    SUPPORTED_GRANT_TYPES,
    SUPPORTED_RESPONSE_TYPES,
    AccessTokenRecord,
    AuthTransaction,
    ClientAuthMethod,
    DnsResolver,
    OAuthProxyConfig,
    ProxyAuthCode,
    RefreshTokenRecord,
    RegisteredOAuthClient,
    append_query_params,
    assert_safe_remote_url,
    build_requester,
    decode_asgi_headers,
    derive_pkce_challenge,
    extract_upstream_subject,
    format_basic_auth,
    generate_pkce_verifier,
    json_error,
    load_pyjwt,
    looks_like_cimd_id,
    matches_audiences,
    method_not_allowed,
    normalize_scopes,
    parse_basic_auth,
    parse_expires_at,
    parse_scope_field,
    parse_single_value_params,
    send_asgi_response,
    sha256_digest,
    validate_endpoint_url,
    validate_redirect_uri,
    verify_pkce_s256,
)
from vertebra.cache import AsyncCacheStore, SyncCacheStore
from vertebra.cache.keys import resolve_relative_key_prefix
from vertebra.framework.routing.router import Route
from vertebra.framework.security import AuthenticatedPrincipal
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import fail_after, run_sync
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from vertebra.framework.app import Vertebra
    from vertebra.utils.http_client import AsyncHttpRequester

__all__ = ("OAuthProxy",)

_logger = logging.getLogger(__name__)


class OAuthProxy:
    """Interactive OAuth 2.1 authorization proxy bridging MCP clients to an upstream IdP.

    Exposes RFC 8414 authorization-server metadata, optional RFC 7591 Dynamic Client
    Registration (DCR), Client ID Metadata Document (CIMD) validation, PKCE S256-only
    authorization, upstream code exchange callback, and token issuance/refresh endpoints.
    All raw tokens, authorization codes, and client secrets are redacted in logs and
    ``__repr__``, and upstream/CIMD HTTP requests enforce HTTPS and SSRF guards.
    """

    __slots__ = (
        "_access_tokens",
        "_auth_codes",
        "_base_path",
        "_cache_store",
        "_cimd_cache",
        "_client",
        "_clock",
        "_config",
        "_dns_resolver",
        "_dynamic_clients",
        "_lock",
        "_max_body_bytes",
        "_metadata_path",
        "_native_public_client",
        "_owns_cache_store",
        "_owns_client",
        "_preregistered_clients",
        "_refresh_in_flight",
        "_refresh_locks",
        "_refresh_tokens",
        "_relative_key_prefix",
        "_transactions",
        "_uses_native_client",
    )

    def __init__(
        self,
        config: OAuthProxyConfig,
        *,
        client: "AsyncHttpRequester | None" = None,
        dns_resolver: DnsResolver | None = None,
        clock: Callable[[], float] = time.time,
        preregistered_clients: Sequence[RegisteredOAuthClient] = (),
        cache_store: SyncCacheStore | AsyncCacheStore | None = None,
        cache_key_prefix: str = "vtb:oauth:",
        max_body_bytes: int = 1_048_576,
    ) -> None:
        self._config = config
        self._max_body_bytes = require_positive_int(max_body_bytes, "max_body_bytes")
        self._owns_client = client is None
        self._client, self._uses_native_client = build_requester(
            client,
            allow_insecure_localhost=config.allow_insecure_localhost,
        )
        self._native_public_client = (
            self._owns_client and self._uses_native_client and not config.allow_insecure_localhost
        )
        self._dns_resolver = dns_resolver
        self._clock = clock
        self._base_path = urlsplit(config.issuer).path.rstrip("/")
        self._metadata_path = f"{METADATA_SERVER_PATH}{self._base_path}" if self._base_path else METADATA_SERVER_PATH
        self._lock = threading.Lock()
        self._preregistered_clients: dict[str, RegisteredOAuthClient] = {}
        self._dynamic_clients: dict[str, RegisteredOAuthClient] = {}
        self._cimd_cache: dict[str, tuple[float, RegisteredOAuthClient]] = {}
        self._transactions: dict[bytes, AuthTransaction] = {}
        self._auth_codes: dict[bytes, ProxyAuthCode] = {}
        self._access_tokens: dict[bytes, AccessTokenRecord] = {}
        self._refresh_tokens: dict[bytes, RefreshTokenRecord] = {}
        self._refresh_in_flight: set[bytes] = set()
        self._refresh_locks: dict[tuple[asyncio.AbstractEventLoop, bytes], tuple[asyncio.Lock, int]] = {}
        self._owns_cache_store = cache_store is None and config.cache_url is not None
        self._cache_store: SyncCacheStore | AsyncCacheStore | None
        if cache_store is not None:
            self._cache_store = cache_store
        elif config.cache_url is not None:
            store_clock = None if clock is time.time else clock
            self._cache_store = SyncCacheStore(config.cache_url, key_prefix=cache_key_prefix, _clock=store_clock)
        else:
            self._cache_store = None
        self._relative_key_prefix = (
            resolve_relative_key_prefix(self._cache_store, cache_key_prefix, owns_store=self._owns_cache_store)
            if self._cache_store is not None
            else ""
        )

        for registered in preregistered_clients:
            if not registered.client_id.strip():
                raise MCPAuthError("Preregistered OAuth client requires a non-empty client_id")
            if not registered.redirect_uris and not (
                registered.grant_types == ("client_credentials",) and registered.token_endpoint_auth_method != "none"
            ):
                raise MCPAuthError("Preregistered OAuth client requires at least one redirect_uri")
            for uri in registered.redirect_uris:
                validate_redirect_uri(uri, config.allowed_redirect_uris)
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
            "grant_types_supported": ["authorization_code", "refresh_token", "client_credentials"],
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
            grant_types=("authorization_code", "refresh_token", "client_credentials"),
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
        if self._metadata_path != METADATA_SERVER_PATH:
            paths.append(METADATA_SERVER_PATH)
        return tuple(dict.fromkeys(paths))

    async def aclose(self) -> None:
        """Close any cache store and native HTTP client owned by this proxy."""
        store = self._cache_store if self._owns_cache_store else None
        if self._owns_cache_store:
            self._cache_store = None
            self._owns_cache_store = False
        client = self._client if self._owns_client and self._uses_native_client else None
        self._owns_client = False
        try:
            if store is not None:
                if isinstance(store, AsyncCacheStore):
                    await store.aclose()
                elif store.scheme in ("memory", "shm"):
                    store.close()
                else:
                    await run_sync(store.close)
        finally:
            if isinstance(client, AsyncHttpClient):
                client.close()

    async def resolve_client(self, client_id: str) -> RegisteredOAuthClient:
        """Resolve a preregistered, dynamically registered, or CIMD OAuth client.

        Raises:
            MCPAuthError: When the client cannot be resolved or fails metadata validation.
        """
        if not client_id.strip():
            raise MCPAuthError("Invalid OAuth client_id")
        with self._lock:
            existing = self._preregistered_clients.get(client_id)
            if existing is None and self._cache_store is None:
                existing = self._dynamic_clients.get(client_id)
        if existing is not None:
            return existing
        if self._cache_store is not None:
            raw_client = await self._cache_get(self._cache_key("client", client_id))
            if raw_client is not None:
                try:
                    return decode_json(raw_client, type=RegisteredOAuthClient)
                except msgspec.DecodeError:
                    _logger.debug("Ignoring malformed cached OAuth client metadata", exc_info=True)
        if self._config.enable_cimd and looks_like_cimd_id(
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
        await assert_safe_remote_url(
            client_id,
            allow_insecure_localhost=self._config.allow_insecure_localhost,
            dns_resolver=self._dns_resolver,
            enforce_os_dns=self._uses_native_client,
            native_public_client=self._native_public_client,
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
            validate_redirect_uri(uri, self._config.allowed_redirect_uris) for uri in raw_redirects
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
            ImproperConfigurationError: When backed by an ``AsyncCacheStore``; use
                ``verify_token_async`` instead.
        """
        if not token or not BEARER_TOKEN_RE.fullmatch(token):
            raise MCPAuthError("Invalid OAuth proxy access token")
        if self._config.jwt_signing_key is not None:
            return self._verify_jwt_token(token)
        store = self._cache_store
        if isinstance(store, AsyncCacheStore):
            raise ImproperConfigurationError(
                "OAuthProxy.verify_token cannot query an AsyncCacheStore synchronously; call verify_token_async instead"
            )
        now = self._clock()
        record: AccessTokenRecord | None = None
        if store is not None:
            key = self._cache_key("at", token)
            raw = store.get(key)
            if raw is not None:
                record = _decode_access_token_record(raw)
                if record is not None and record.expires_at <= now:
                    try:
                        store.delete(key)
                    except Exception:
                        _logger.debug("Best-effort expired access token deletion failed", exc_info=True)
                    record = None
        else:
            digest = sha256_digest(token)
            with self._lock:
                record = self._access_tokens.get(digest)
                if record is not None and record.expires_at <= now:
                    self._access_tokens.pop(digest, None)
                    record = None
        if record is None:
            raise MCPAuthError("Invalid or expired OAuth proxy access token")
        return self._principal_from_access_record(record)

    async def verify_token_async(self, token: str) -> AuthenticatedPrincipal:
        """Asynchronously verify a proxy-issued Bearer access token across sync or async cache stores.

        Raises:
            MCPAuthError: When the token is unknown, malformed, expired, or invalid.
        """
        if not token or not BEARER_TOKEN_RE.fullmatch(token):
            raise MCPAuthError("Invalid OAuth proxy access token")
        if self._config.jwt_signing_key is not None:
            return self._verify_jwt_token(token)
        now = self._clock()
        record: AccessTokenRecord | None = None
        if self._cache_store is not None:
            key = self._cache_key("at", token)
            raw = await self._cache_get(key)
            if raw is not None:
                record = _decode_access_token_record(raw)
                if record is not None and record.expires_at <= now:
                    await self._best_effort_cache_delete(key)
                    record = None
        else:
            digest = sha256_digest(token)
            with self._lock:
                record = self._access_tokens.get(digest)
                if record is not None and record.expires_at <= now:
                    self._access_tokens.pop(digest, None)
                    record = None
        if record is None:
            raise MCPAuthError("Invalid or expired OAuth proxy access token")
        return self._principal_from_access_record(record)

    async def revoke_token(self, token: str) -> bool:
        """Revoke an opaque proxy-issued access or refresh token across shared stores."""
        if not token:
            return False
        if self._cache_store is not None:
            removed_at = await self._cache_delete(self._cache_key("at", token))
            removed_rt = await self._cache_delete(self._cache_key("rt", token))
            return removed_at or removed_rt
        digest = sha256_digest(token)
        with self._lock:
            removed_at = self._access_tokens.pop(digest, None) is not None
            removed_rt = self._refresh_tokens.pop(digest, None) is not None
        return removed_at or removed_rt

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
        if norm_path in {self._metadata_path, METADATA_SERVER_PATH}:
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
            return method_not_allowed("GET, HEAD")

        endpoint = self._match_endpoint(norm_path)
        if endpoint == "register":
            if not self._config.enable_dcr:
                return json_error(404, "not_found", "Dynamic client registration is disabled")
            if upper_method != "POST":
                return method_not_allowed("POST")
            return await self._handle_register(body)
        if endpoint == "authorize":
            if upper_method != "GET":
                return method_not_allowed("GET")
            await self._ensure_upstream_ready()
            return await self._handle_authorize(query_string)
        if endpoint == "callback":
            if upper_method != "GET":
                return method_not_allowed("GET")
            await self._ensure_upstream_ready()
            return await self._handle_callback(query_string)
        if endpoint == "token":
            if upper_method != "POST":
                return method_not_allowed("POST")
            await self._ensure_upstream_ready()
            return await self._handle_token(lower_headers, body)
        return json_error(404, "not_found", "Unknown OAuth proxy endpoint")

    async def __call__(
        self,
        scope: Mapping[str, Any],
        receive: Callable[..., Any],
        send: Callable[..., Any],
    ) -> None:
        """Serve OAuth 2.1 proxy endpoints as a standalone ASGI 3.0 application."""
        if scope.get("type") == "lifespan":
            await handle_asgi_lifespan(receive, send, log=_logger, label="OAuthProxy")
            return
        method = str(scope.get("method", "GET")).upper()
        path = str(scope.get("path", "/"))
        raw_query = scope.get("query_string", b"")
        query_string = raw_query.decode("latin-1") if isinstance(raw_query, (bytes, bytearray)) else str(raw_query)
        headers = decode_asgi_headers(scope.get("headers", ()))
        raw_content_length = headers.get("content-length")
        if raw_content_length is not None:
            try:
                declared_length = int(raw_content_length.strip())
            except ValueError:
                declared_length = -1
            if declared_length > self._max_body_bytes:
                await send_asgi_response(send, json_error(413, "invalid_request", "Payload Too Large"))
                return
        body = await read_asgi_body(receive, max_bytes=self._max_body_bytes, stop_on_disconnect=True)
        if body is None:
            await send_asgi_response(send, json_error(413, "invalid_request", "Payload Too Large"))
            return
        response = await self.handle_request(method, path, query_string=query_string, headers=headers, body=body)
        await send_asgi_response(send, response)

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

    def mount(self, app: "Vertebra") -> None:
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
            *(() if self._metadata_path == METADATA_SERVER_PATH else (METADATA_SERVER_PATH,)),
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

    async def _handle_register(self, body: bytes) -> MCPHttpResponse:
        try:
            payload = decode_json(body)
        except msgspec.DecodeError:
            return json_error(400, "invalid_client_metadata", "Registration body must be valid JSON")
        if not isinstance(payload, Mapping):
            return json_error(400, "invalid_client_metadata", "Registration body must be a JSON object")

        auth_method = payload.get("token_endpoint_auth_method", "none")
        if not isinstance(auth_method, str) or auth_method not in DCR_AUTH_METHODS:
            return json_error(400, "invalid_client_metadata", "Unsupported token_endpoint_auth_method")

        raw_grants = payload.get("grant_types", ["authorization_code", "refresh_token"])
        if (
            not isinstance(raw_grants, list)
            or not raw_grants
            or any(not isinstance(g, str) or g not in SUPPORTED_GRANT_TYPES for g in raw_grants)
        ):
            return json_error(400, "invalid_client_metadata", "Unsupported grant_types")
        grant_types = tuple(dict.fromkeys(raw_grants))
        client_credentials_only = grant_types == ("client_credentials",) and auth_method != "none"

        raw_redirects = payload.get("redirect_uris")
        if raw_redirects is None or raw_redirects == []:
            if not client_credentials_only:
                return json_error(400, "invalid_redirect_uri", "redirect_uris must be a non-empty list of strings")
            validated_redirects: tuple[str, ...] = ()
        elif not isinstance(raw_redirects, list) or any(not isinstance(u, str) for u in raw_redirects):
            return json_error(400, "invalid_redirect_uri", "redirect_uris must be a non-empty list of strings")
        else:
            try:
                validated_redirects = tuple(
                    validate_redirect_uri(uri, self._config.allowed_redirect_uris) for uri in raw_redirects
                )
            except MCPAuthError as exc:
                return json_error(400, "invalid_redirect_uri", str(exc))

        raw_responses = payload.get("response_types", [] if client_credentials_only else ["code"])
        if (
            not isinstance(raw_responses, list)
            or (not raw_responses and not client_credentials_only)
            or any(not isinstance(r, str) or r not in SUPPORTED_RESPONSE_TYPES for r in raw_responses)
        ):
            return json_error(400, "invalid_client_metadata", "Unsupported response_types")

        raw_name = payload.get("client_name", "")
        if not isinstance(raw_name, str):
            return json_error(400, "invalid_client_metadata", "client_name must be a string")

        now = self._clock()
        client_id = f"vtb_cli_{secrets.token_urlsafe(18)}"
        raw_secret: str | None = None
        secret_hash: bytes | None = None
        if auth_method != "none":
            raw_secret = f"vtb_sec_{secrets.token_urlsafe(32)}"
            secret_hash = sha256_digest(raw_secret)

        record = RegisteredOAuthClient(
            client_id=client_id,
            redirect_uris=validated_redirects,
            token_endpoint_auth_method=cast("ClientAuthMethod", auth_method),
            grant_types=grant_types,
            response_types=tuple(dict.fromkeys(raw_responses)),
            client_name=raw_name,
            client_secret_hash=secret_hash,
            issued_at=now,
            is_dynamic=True,
        )
        if self._cache_store is not None:
            await self._cache_set(self._cache_key("client", client_id), encode_json_bytes(record))
        else:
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
            params = parse_single_value_params(query_string)
        except MCPAuthError as exc:
            return json_error(400, "invalid_request", str(exc))

        client_id = params.get("client_id", "")
        try:
            client = await self.resolve_client(client_id)
        except MCPAuthError as exc:
            return json_error(400, "invalid_client", str(exc))

        redirect_uri = params.get("redirect_uri", "")
        if not redirect_uri or redirect_uri not in client.redirect_uris:
            return json_error(400, "invalid_redirect_uri", "redirect_uri is not registered for this client")
        try:
            validate_redirect_uri(redirect_uri, self._config.allowed_redirect_uris)
        except MCPAuthError as exc:
            return json_error(400, "invalid_redirect_uri", str(exc))

        if params.get("response_type") != "code":
            return json_error(400, "unsupported_response_type", "Only response_type=code is supported")

        code_challenge_method = params.get("code_challenge_method", "")
        code_challenge = params.get("code_challenge", "")
        if code_challenge_method != PKCE_METHOD_S256:
            return json_error(400, "invalid_request", "PKCE code_challenge_method must be S256")
        if not PKCE_CHALLENGE_RE.fullmatch(code_challenge):
            return json_error(400, "invalid_request", "Invalid or missing PKCE code_challenge")

        raw_scope = params.get("scope", "")
        try:
            requested_scopes = normalize_scopes(tuple(raw_scope.split())) if raw_scope else self._config.default_scopes
        except MCPAuthError as exc:
            return json_error(400, "invalid_scope", str(exc))

        try:
            resource = self._resolve_resource_indicator(params.get("resource"))
        except MCPAuthError as exc:
            return json_error(400, "invalid_target", str(exc))

        try:
            await assert_safe_remote_url(
                self._config.upstream_authorization_endpoint,
                allow_insecure_localhost=self._config.allow_insecure_localhost,
                dns_resolver=self._dns_resolver,
                enforce_os_dns=self._uses_native_client,
                native_public_client=False,
                label="upstream_authorization_endpoint",
            )
        except MCPAuthError as exc:
            return json_error(400, "server_error", str(exc))

        now = self._clock()
        upstream_state = secrets.token_urlsafe(32)
        upstream_verifier = generate_pkce_verifier() if self._config.upstream_pkce else None
        tx = AuthTransaction(
            client_id=client.client_id,
            redirect_uri=redirect_uri,
            client_state=params.get("state"),
            code_challenge=code_challenge,
            scopes=requested_scopes,
            resource=resource,
            upstream_code_verifier=upstream_verifier,
            expires_at=now + self._config.code_ttl_seconds,
        )
        if self._cache_store is not None:
            await self._cache_set(
                self._cache_key("tx", upstream_state),
                encode_json_bytes(tx),
                ttl=self._config.code_ttl_seconds,
            )
        else:
            with self._lock:
                self._store_bounded(
                    self._transactions,
                    sha256_digest(upstream_state),
                    tx,
                    now=now,
                    capacity=self._config.max_pending_transactions,
                )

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

        redirect_url = append_query_params(self._config.upstream_authorization_endpoint, upstream_params)
        return MCPHttpResponse(
            status=302,
            headers={"Location": redirect_url, "Cache-Control": "no-store", "Pragma": "no-cache"},
            body=b"",
        )

    async def _handle_callback(self, query_string: str) -> MCPHttpResponse:
        try:
            params = parse_single_value_params(query_string)
        except MCPAuthError as exc:
            return json_error(400, "invalid_request", str(exc))

        state = params.get("state", "")
        if not state:
            return json_error(400, "invalid_request", "Missing OAuth state parameter")
        now = self._clock()
        if self._cache_store is not None:
            tx = await self._consume_cached_record("tx", state, AuthTransaction, now)
        else:
            with self._lock:
                tx = self._transactions.pop(sha256_digest(state), None)
            if tx is not None and tx.expires_at <= now:
                tx = None
        if tx is None:
            return json_error(400, "invalid_request", "Invalid or expired OAuth state")

        upstream_error = params.get("error")
        if upstream_error:
            safe_error = upstream_error if ERROR_TOKEN_RE.fullmatch(upstream_error) else "server_error"
            error_params: dict[str, str] = {"error": safe_error}
            if tx.client_state is not None:
                error_params["state"] = tx.client_state
            return MCPHttpResponse(
                status=302,
                headers={
                    "Location": append_query_params(tx.redirect_uri, error_params),
                    "Cache-Control": "no-store",
                    "Pragma": "no-cache",
                },
                body=b"",
            )

        upstream_code = params.get("code", "")
        if not upstream_code:
            return json_error(400, "invalid_request", "Missing upstream authorization code")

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
            return json_error(502, "server_error", "Upstream OAuth token exchange failed")

        upstream_access = upstream_doc.get("access_token")
        if not isinstance(upstream_access, str) or not upstream_access:
            return json_error(502, "server_error", "Upstream OAuth response omitted access_token")
        raw_refresh = upstream_doc.get("refresh_token")
        upstream_refresh = raw_refresh if isinstance(raw_refresh, str) and raw_refresh else None
        upstream_expires_at = parse_expires_at(upstream_doc.get("expires_in"), now)
        granted_scopes = parse_scope_field(upstream_doc.get("scope")) or tx.scopes
        subject = extract_upstream_subject(upstream_doc, tx.client_id)

        proxy_code = secrets.token_urlsafe(32)
        code_record = ProxyAuthCode(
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
        if self._cache_store is not None:
            await self._cache_set(
                self._cache_key("code", proxy_code),
                encode_json_bytes(code_record),
                ttl=self._config.code_ttl_seconds,
            )
        else:
            with self._lock:
                self._store_bounded(
                    self._auth_codes,
                    sha256_digest(proxy_code),
                    code_record,
                    now=now,
                    capacity=self._config.max_pending_transactions,
                )

        redirect_params: dict[str, str] = {"code": proxy_code}
        if tx.client_state is not None:
            redirect_params["state"] = tx.client_state
        return MCPHttpResponse(
            status=302,
            headers={
                "Location": append_query_params(tx.redirect_uri, redirect_params),
                "Cache-Control": "no-store",
                "Pragma": "no-cache",
            },
            body=b"",
        )

    async def _handle_token(self, headers: Mapping[str, str], body: bytes) -> MCPHttpResponse:
        try:
            form = parse_single_value_params(body.decode("utf-8"))
        except (UnicodeDecodeError, MCPAuthError):
            return json_error(400, "invalid_request", "Token request body must be valid form-encoded parameters")

        grant_type = form.get("grant_type", "")
        if grant_type == "authorization_code":
            return await self._exchange_authorization_code(headers, form)
        if grant_type == "refresh_token":
            return await self._exchange_refresh_token(headers, form)
        if grant_type == "client_credentials":
            return await self._exchange_client_credentials(headers, form)
        return json_error(400, "unsupported_grant_type", "Unsupported OAuth grant_type")

    async def _exchange_authorization_code(
        self,
        headers: Mapping[str, str],
        form: Mapping[str, str],
    ) -> MCPHttpResponse:
        code = form.get("code", "")
        redirect_uri = form.get("redirect_uri", "")
        code_verifier = form.get("code_verifier", "")
        if not code or not redirect_uri or not code_verifier:
            return json_error(400, "invalid_request", "Missing required code, redirect_uri, or code_verifier")

        now = self._clock()
        if self._cache_store is not None:
            record = await self._consume_cached_record("code", code, ProxyAuthCode, now)
        else:
            with self._lock:
                record = self._auth_codes.pop(sha256_digest(code), None)
            if record is not None and record.expires_at <= now:
                record = None
        if record is None:
            return json_error(400, "invalid_grant", "Invalid or expired authorization code")

        try:
            client = await self._authenticate_token_client(headers, form, expected_client_id=record.client_id)
        except MCPAuthError as exc:
            return json_error(401, "invalid_client", str(exc))

        if not hmac.compare_digest(redirect_uri, record.redirect_uri):
            return json_error(400, "invalid_grant", "redirect_uri does not match authorization request")
        if not verify_pkce_s256(code_verifier, record.code_challenge):
            return json_error(400, "invalid_grant", "PKCE S256 verification failed")

        return await self._issue_proxy_tokens(
            client_id=client.client_id,
            subject=record.subject,
            scopes=record.scopes,
            resource=record.resource,
            upstream_access_token=record.upstream_access_token,
            upstream_refresh_token=record.upstream_refresh_token,
            upstream_expires_at=record.upstream_expires_at,
            now=now,
        )

    @contextlib.asynccontextmanager
    async def _acquire_refresh_lock(self, token_digest: bytes) -> AsyncGenerator[None]:
        key = (asyncio.get_running_loop(), token_digest)
        with self._lock:
            entry = self._refresh_locks.get(key)
            if entry is None:
                lock = asyncio.Lock()
                self._refresh_locks[key] = (lock, 1)
            else:
                lock = entry[0]
                self._refresh_locks[key] = (lock, entry[1] + 1)
        try:
            async with lock:
                yield
        finally:
            with self._lock:
                current = self._refresh_locks.get(key)
                if current is not None and current[0] is lock:
                    if current[1] <= 1:
                        self._refresh_locks.pop(key, None)
                    else:
                        self._refresh_locks[key] = (lock, current[1] - 1)

    async def _exchange_refresh_token(
        self,
        headers: Mapping[str, str],
        form: Mapping[str, str],
    ) -> MCPHttpResponse:
        raw_refresh = form.get("refresh_token", "")
        if not raw_refresh:
            return json_error(400, "invalid_request", "Missing refresh_token")

        token_digest = sha256_digest(raw_refresh)
        async with self._acquire_refresh_lock(token_digest):
            now = self._clock()
            if self._cache_store is not None:
                record = await self._peek_cached_record("rt", raw_refresh, RefreshTokenRecord, now)
            else:
                with self._lock:
                    record = self._refresh_tokens.get(token_digest)
                    if record is not None and record.expires_at <= now:
                        self._refresh_tokens.pop(token_digest, None)
                        record = None
            if record is None:
                return json_error(400, "invalid_grant", "Invalid or expired refresh_token")

            try:
                client = await self._authenticate_token_client(headers, form, expected_client_id=record.client_id)
            except MCPAuthError as exc:
                return json_error(401, "invalid_client", str(exc))

            raw_scope = form.get("scope", "")
            granted_scopes = record.scopes
            if raw_scope:
                try:
                    requested = normalize_scopes(tuple(raw_scope.split()))
                except MCPAuthError as exc:
                    return json_error(400, "invalid_scope", str(exc))
                if not set(requested).issubset(record.scopes):
                    return json_error(400, "invalid_scope", "Requested scope exceeds originally granted scopes")
                granted_scopes = requested

            upstream_access = record.upstream_access_token
            upstream_refresh = record.upstream_refresh_token
            upstream_expires_at = record.upstream_expires_at
            has_expiring_upstream = upstream_refresh is not None and upstream_expires_at is not None
            needs_upstream_refresh = (
                upstream_refresh is not None and upstream_expires_at is not None and upstream_expires_at <= now
            )
            cache_claim_key: str | None = None
            cache_claim_token: bytes | None = None
            claim_release_deadline_mono = 0.0
            claim_release_deadline_clock: float | None = None
            upstream_deadline_mono: float | None = None
            claimed_memory = False
            if self._cache_store is not None:
                if has_expiring_upstream:
                    claim_key = f"{self._cache_key('rt', raw_refresh)}:refreshing"
                    claim_ttl = max(1.0, min(60.0, record.expires_at - now))
                    claim_token = secrets.token_bytes(16)
                    claim_started_mono = time.monotonic()
                    claim_started_clock = None if self._clock is time.time else self._clock()
                    if not await self._cache_add(claim_key, claim_token, ttl=claim_ttl):
                        return json_error(400, "invalid_grant", "Invalid or expired refresh_token")
                    cache_claim_key = claim_key
                    cache_claim_token = claim_token
                    release_window = claim_ttl - min(1.0, claim_ttl * 0.1)
                    claim_release_deadline_mono = claim_started_mono + release_window
                    if claim_started_clock is not None:
                        claim_release_deadline_clock = claim_started_clock + release_window
                    upstream_budget = claim_ttl - min(5.0, claim_ttl * 0.25)
                    upstream_deadline_mono = claim_started_mono + upstream_budget
            elif needs_upstream_refresh:
                with self._lock:
                    if token_digest in self._refresh_in_flight or token_digest not in self._refresh_tokens:
                        return json_error(400, "invalid_grant", "Invalid or expired refresh_token")
                    self._refresh_in_flight.add(token_digest)
                    claimed_memory = True

            try:
                if needs_upstream_refresh and upstream_refresh is not None:
                    if self._cache_store is not None:
                        rechecked = await self._peek_cached_record("rt", raw_refresh, RefreshTokenRecord, self._clock())
                        if rechecked is None:
                            return json_error(400, "invalid_grant", "Invalid or expired refresh_token")
                    refresh_form: dict[str, str] = {
                        "grant_type": "refresh_token",
                        "refresh_token": upstream_refresh,
                    }
                    try:
                        if upstream_deadline_mono is not None:
                            remaining_budget = upstream_deadline_mono - time.monotonic()
                            if remaining_budget <= 0:
                                return json_error(400, "invalid_grant", "Upstream refresh token exchange failed")
                            async with fail_after(remaining_budget):
                                refreshed_doc = await self._post_upstream_token(refresh_form)
                        else:
                            refreshed_doc = await self._post_upstream_token(refresh_form)
                    except (MCPAuthError, TimeoutError):
                        return json_error(400, "invalid_grant", "Upstream refresh token exchange failed")
                    new_upstream_access = refreshed_doc.get("access_token")
                    if not isinstance(new_upstream_access, str) or not new_upstream_access:
                        return json_error(400, "invalid_grant", "Upstream refresh omitted access_token")
                    upstream_access = new_upstream_access
                    new_upstream_refresh = refreshed_doc.get("refresh_token")
                    if isinstance(new_upstream_refresh, str) and new_upstream_refresh:
                        upstream_refresh = new_upstream_refresh
                    upstream_expires_at = parse_expires_at(refreshed_doc.get("expires_in"), now)

                consume_now = self._clock()
                if self._cache_store is not None:
                    consumed = await self._consume_cached_record("rt", raw_refresh, RefreshTokenRecord, consume_now)
                else:
                    with self._lock:
                        if not claimed_memory and token_digest in self._refresh_in_flight:
                            consumed = None
                        else:
                            consumed = self._refresh_tokens.pop(token_digest, None)
                    if consumed is not None and consumed.expires_at <= consume_now:
                        consumed = None
            finally:
                if cache_claim_key is not None and cache_claim_token is not None:
                    await self._release_refresh_claim(
                        cache_claim_key,
                        cache_claim_token,
                        deadline_mono=claim_release_deadline_mono,
                        deadline_clock=claim_release_deadline_clock,
                    )
                if claimed_memory:
                    with self._lock:
                        self._refresh_in_flight.discard(token_digest)

            if consumed is None:
                return json_error(400, "invalid_grant", "Invalid or expired refresh_token")

            return await self._issue_proxy_tokens(
                client_id=client.client_id,
                subject=consumed.subject,
                scopes=granted_scopes,
                resource=consumed.resource,
                upstream_access_token=upstream_access,
                upstream_refresh_token=upstream_refresh,
                upstream_expires_at=upstream_expires_at,
                now=consume_now,
            )

    async def _exchange_client_credentials(
        self,
        headers: Mapping[str, str],
        form: Mapping[str, str],
    ) -> MCPHttpResponse:
        try:
            client = await self._authenticate_token_client(headers, form)
        except MCPAuthError as exc:
            return json_error(401, "invalid_client", str(exc))
        if client.token_endpoint_auth_method == "none":
            return json_error(401, "invalid_client", "Public clients cannot use client_credentials grant")
        if "client_credentials" not in client.grant_types:
            return json_error(400, "unauthorized_client", "Client is not authorized for client_credentials grant")

        raw_scope = form.get("scope", "")
        scope_parts = tuple(raw_scope.split())
        allowed_pool: tuple[str, ...] | None
        if client.allowed_scopes is not None:
            allowed_pool = client.allowed_scopes
        elif self._config.default_scopes:
            allowed_pool = self._config.default_scopes
        else:
            allowed_pool = None
        if scope_parts:
            try:
                requested = normalize_scopes(scope_parts)
            except MCPAuthError as exc:
                return json_error(400, "invalid_scope", str(exc))
            if allowed_pool is not None and not set(requested).issubset(allowed_pool):
                return json_error(400, "invalid_scope", "Requested scope is not permitted for this client")
            granted_scopes = requested
        elif client.allowed_scopes is not None:
            granted_scopes = client.allowed_scopes
        else:
            granted_scopes = self._config.default_scopes

        try:
            resource = self._resolve_resource_indicator(form.get("resource"))
        except MCPAuthError as exc:
            return json_error(400, "invalid_target", str(exc))

        return await self._issue_proxy_tokens(
            client_id=client.client_id,
            subject=client.client_id,
            scopes=granted_scopes,
            resource=resource,
            upstream_access_token="",
            upstream_refresh_token=None,
            upstream_expires_at=None,
            now=self._clock(),
            include_refresh_token=False,
        )

    def _resolve_resource_indicator(self, raw_resource: str | None) -> str | None:
        resource = raw_resource or self._config.resource
        if resource is None:
            return None
        try:
            validate_endpoint_url(
                resource,
                allow_insecure_localhost=self._config.allow_insecure_localhost,
                label="resource",
            )
        except MCPAuthError:
            raise MCPAuthError("Invalid OAuth resource indicator") from None
        if self._config.resource is not None and resource != self._config.resource:
            raise MCPAuthError("Requested resource does not match configured MCP resource")
        return resource

    async def _authenticate_token_client(
        self,
        headers: Mapping[str, str],
        form: Mapping[str, str],
        *,
        expected_client_id: str | None = None,
    ) -> RegisteredOAuthClient:
        basic_creds = parse_basic_auth(headers.get("authorization"))
        form_client_id = form.get("client_id")
        form_secret = form.get("client_secret")
        if basic_creds is not None and (form_client_id is not None or form_secret is not None):
            raise MCPAuthError("Client must not supply multiple authentication mechanisms")
        client_secret: str | None
        if basic_creds is not None:
            client_id, client_secret = basic_creds
            used_method: ClientAuthMethod = "client_secret_basic"
        else:
            client_id = form_client_id or ""
            client_secret = form_secret
            used_method = "client_secret_post" if client_secret is not None else "none"
        if not client_id or (expected_client_id is not None and not hmac.compare_digest(client_id, expected_client_id)):
            raise MCPAuthError("OAuth client_id mismatch")
        client = await self.resolve_client(client_id)
        if client.token_endpoint_auth_method == "none":
            if client_secret is not None:
                raise MCPAuthError("Public OAuth client must not send a client_secret")
            return client
        if used_method != client.token_endpoint_auth_method or not client_secret or client.client_secret_hash is None:
            raise MCPAuthError("Invalid OAuth client credentials")
        if not hmac.compare_digest(sha256_digest(client_secret), client.client_secret_hash):
            raise MCPAuthError("Invalid OAuth client credentials")
        return client

    async def _issue_proxy_tokens(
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
        include_refresh_token: bool = True,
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
            access_record = AccessTokenRecord(
                client_id=client_id,
                subject=subject,
                scopes=scopes,
                audience=audience,
                issued_at=now,
                expires_at=expires_at,
                upstream_access_token=upstream_access_token,
            )
            if self._cache_store is not None:
                await self._cache_set(
                    self._cache_key("at", access_token),
                    encode_json_bytes(access_record),
                    ttl=ttl,
                )
            else:
                with self._lock:
                    self._store_bounded(
                        self._access_tokens,
                        sha256_digest(access_token),
                        access_record,
                        now=now,
                        capacity=self._config.max_active_tokens,
                    )

        payload: dict[str, Any] = {
            "access_token": access_token,
            "token_type": "Bearer",
            "expires_in": max(1, int(ttl)),
        }
        if include_refresh_token:
            refresh_token = f"vtb_rt_{secrets.token_urlsafe(32)}"
            refresh_record = RefreshTokenRecord(
                client_id=client_id,
                subject=subject,
                scopes=scopes,
                resource=resource,
                upstream_access_token=upstream_access_token,
                upstream_refresh_token=upstream_refresh_token,
                upstream_expires_at=upstream_expires_at,
                expires_at=now + self._config.refresh_token_ttl_seconds,
            )
            if self._cache_store is not None:
                await self._cache_set(
                    self._cache_key("rt", refresh_token),
                    encode_json_bytes(refresh_record),
                    ttl=self._config.refresh_token_ttl_seconds,
                )
            else:
                with self._lock:
                    self._store_bounded(
                        self._refresh_tokens,
                        sha256_digest(refresh_token),
                        refresh_record,
                        now=now,
                        capacity=self._config.max_active_tokens,
                    )
            payload["refresh_token"] = refresh_token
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
        jwt_mod = load_pyjwt()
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
        jwt_mod = load_pyjwt()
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
        if not matches_audiences(claims.get("aud"), (expected_aud,)):
            raise MCPAuthError("OAuth proxy access token audience mismatch")
        sub = claims.get("sub")
        if not isinstance(sub, str) or not sub.strip():
            raise MCPAuthError("OAuth proxy access token lacks a valid subject")
        scopes = parse_scope_field(claims.get("scope"))
        return AuthenticatedPrincipal(sub=sub, scopes=scopes, claims=dict(claims))

    async def _post_upstream_token(self, data: dict[str, str]) -> Mapping[str, Any]:
        endpoint = self._config.upstream_token_endpoint
        await assert_safe_remote_url(
            endpoint,
            allow_insecure_localhost=self._config.allow_insecure_localhost,
            dns_resolver=self._dns_resolver,
            enforce_os_dns=self._uses_native_client,
            native_public_client=self._native_public_client,
            label="upstream_token_endpoint",
        )
        headers: dict[str, str] = {
            "Accept": "application/json",
            "Content-Type": "application/x-www-form-urlencoded",
        }
        form = dict(data)
        if self._config.upstream_token_auth_method == "client_secret_basic":
            headers["Authorization"] = format_basic_auth(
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

    def _principal_from_access_record(self, record: AccessTokenRecord) -> AuthenticatedPrincipal:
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

    def _cache_key(self, kind: str, raw_value: str) -> str:
        return f"{self._relative_key_prefix}{kind}:{sha256_digest(raw_value).hex()}"

    async def _cache_get(self, key: str) -> bytes | None:
        store = self._cache_store
        if store is None:
            return None
        if isinstance(store, AsyncCacheStore):
            return await store.get(key)
        if store.scheme in ("memory", "shm"):
            return store.get(key)
        return await run_sync(store.get, key)

    async def _cache_set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
        store = self._cache_store
        if store is None:
            return
        if isinstance(store, AsyncCacheStore):
            await store.set(key, value, ttl=ttl)
            return
        if store.scheme in ("memory", "shm"):
            store.set(key, value, ttl=ttl)
            return
        await run_sync(functools.partial(store.set, key, value, ttl=ttl))

    async def _cache_add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        store = self._cache_store
        if store is None:
            return False
        if isinstance(store, AsyncCacheStore):
            return await store.add(key, value, ttl=ttl)
        if store.scheme in ("memory", "shm"):
            return store.add(key, value, ttl=ttl)
        return await run_sync(functools.partial(store.add, key, value, ttl=ttl))

    async def _cache_delete(self, key: str) -> bool:
        store = self._cache_store
        if store is None:
            return False
        if isinstance(store, AsyncCacheStore):
            return await store.delete(key)
        if store.scheme in ("memory", "shm"):
            return store.delete(key)
        return await run_sync(store.delete, key)

    async def _best_effort_cache_delete(self, key: str) -> None:
        try:
            await self._cache_delete(key)
        except Exception:
            _logger.debug("Best-effort OAuth cache record deletion failed", exc_info=True)

    async def _release_refresh_claim(
        self,
        key: str,
        owner_token: bytes,
        *,
        deadline_mono: float,
        deadline_clock: float | None,
    ) -> None:
        """Delete a refresh claim only while owned by ``owner_token`` and before its release deadline."""
        if time.monotonic() >= deadline_mono or (deadline_clock is not None and self._clock() >= deadline_clock):
            return
        try:
            current = await self._cache_get(key)
            if current is None or not hmac.compare_digest(current, owner_token):
                return
            if time.monotonic() >= deadline_mono or (deadline_clock is not None and self._clock() >= deadline_clock):
                return
            await self._cache_delete(key)
        except Exception:
            _logger.debug("Best-effort OAuth refresh claim release failed", exc_info=True)

    async def _peek_cached_record[T: (AuthTransaction, ProxyAuthCode, RefreshTokenRecord)](
        self,
        kind: str,
        raw_value: str,
        record_type: type[T],
        now: float,
    ) -> T | None:
        record_key = self._cache_key(kind, raw_value)
        raw = await self._cache_get(record_key)
        if raw is None:
            return None
        try:
            record = decode_json(raw, type=record_type)
        except msgspec.DecodeError:
            return None
        if record.expires_at <= now:
            await self._best_effort_cache_delete(record_key)
            return None
        if await self._cache_get(f"{record_key}:consumed") is not None:
            return None
        return record

    async def _consume_cached_record[T: (AuthTransaction, ProxyAuthCode, RefreshTokenRecord)](
        self,
        kind: str,
        raw_value: str,
        record_type: type[T],
        now: float,
    ) -> T | None:
        record_key = self._cache_key(kind, raw_value)
        raw = await self._cache_get(record_key)
        if raw is None:
            return None
        try:
            record = decode_json(raw, type=record_type)
        except msgspec.DecodeError:
            return None
        remaining_ttl = record.expires_at - now
        if remaining_ttl <= 0:
            await self._best_effort_cache_delete(record_key)
            return None
        claim_key = f"{record_key}:consumed"
        if not await self._cache_add(claim_key, b"1", ttl=max(1.0, remaining_ttl)):
            return None
        await self._best_effort_cache_delete(record_key)
        return record

    @classmethod
    def _store_bounded(
        cls,
        store: dict[bytes, Any],
        key: bytes,
        record: Any,
        *,
        now: float,
        capacity: int,
    ) -> None:
        while store:
            first_key = next(iter(store))
            if store[first_key].expires_at <= now:
                del store[first_key]
            else:
                break
        if len(store) >= capacity:
            cls._prune_expired(store, now)
            if len(store) >= capacity:
                del store[next(iter(store))]
        store[key] = record

    @staticmethod
    def _prune_expired(store: dict[bytes, Any], now: float) -> None:
        expired = [key for key, item in store.items() if item.expires_at <= now]
        for key in expired:
            store.pop(key, None)


def _decode_access_token_record(raw: bytes) -> AccessTokenRecord | None:
    try:
        return decode_json(raw, type=AccessTokenRecord)
    except msgspec.DecodeError:
        return None
