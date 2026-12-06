"""SecurityPlugin wiring authentication, guards, CSRF, rate limiting, and SecurityContext DI."""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Annotated, Any

import anyio
import msgspec

from vertebra._vertebra import Request
from vertebra.framework._exceptions import NotAuthorizedException, TooManyRequestsException
from vertebra.framework._plugins import InitPlugin
from vertebra.framework.di import Dependency, Provider, TypeDependency
from vertebra.framework.security._config import IapConfig, JWKSConfig, RateLimitConfig, SecurityConfig
from vertebra.framework.security._principal import (
    JWKSUnavailableError,
    NoCredentials,
    PermissionDeniedError,
    Principal,
    SecurityContext,
)
from vertebra.framework.security._surface import (
    MCPSurfaceMiddleware,
    _decode_request_raw_path,
    _find_cookie,
    _forwarded_hop,
    _matches_excluded_path,
    _normalize_exclude_patterns,
)
from vertebra.framework.security.csrf import CsrfMiddleware
from vertebra.framework.security.jwt import JWKSVerifier, JWTAuthGuard
from vertebra.framework.security.rate_limit import RateLimitGuard
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra.framework._config import AppConfig
    from vertebra.framework.di import DependencyKey
    from vertebra.framework.security._surface import _NormalizedExcludePatterns

__all__ = (
    "MCPSurfaceMiddleware",
    "SecurityPlugin",
    "collect_guard_security_keys",
)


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
        self._rate_limiter: RateLimitGuard | None = (
            RateLimitGuard(
                capacity=rate_limit.requests_per_window,
                refill_rate=rate_limit.requests_per_window / rate_limit.window_seconds,
                max_keys=rate_limit.max_keys,
            )
            if rate_limit is not None
            else None
        )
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
        """Aggregate ``SecurityConfig`` active for this plugin."""
        return self._config

    @property
    def csrf_middleware(self) -> CsrfMiddleware | None:
        """Constructed ``CsrfMiddleware``, or None when CSRF protection is disabled."""
        return self._csrf_middleware

    @property
    def rate_limiter(self) -> RateLimitGuard | None:
        """Constructed ``RateLimitGuard``, or None when rate limiting is disabled."""
        return self._rate_limiter

    @property
    def jwt_auth(self) -> JWTAuthGuard | None:
        """Configured HMAC ``JWTAuthGuard``, or None when absent."""
        return self._jwt_auth

    @property
    def jwks_verifier(self) -> JWKSVerifier | None:
        """Configured ``JWKSVerifier``, or None when asymmetric JWKS verification is disabled."""
        return self._jwks_verifier

    @property
    def iap_source(self) -> Any | None:
        """Primary configured IAP identity source, or None when IAP is disabled."""
        return self._iap_source

    @property
    def iap_sources(self) -> tuple[Any, ...]:
        """Configured IAP identity sources in evaluation order."""
        return tuple(source for _name, _header, source in self._iap_sources)

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        """Register security configuration, authentication providers, guards, CSRF, and rate limiting."""
        app_config.state[self._state_key] = self._config
        app_config.state["security_plugin"] = self
        app_config.dependencies.setdefault(
            SecurityConfig,
            Provider.value(self._config, key=SecurityConfig, scope="app"),
        )

        if self._rate_limiter is not None and self._config.rate_limit is not None:
            app_config.state["rate_limiter"] = self._rate_limiter
            app_config.dependencies.setdefault(
                RateLimitGuard,
                Provider.value(self._rate_limiter, key=RateLimitGuard, scope="app"),
            )
            app_config.dependencies.setdefault(
                "rate_limiter",
                Provider.value(self._rate_limiter, key="rate_limiter", scope="app"),
            )
            app_config.guards.append(
                self._make_rate_limit_guard(
                    self._rate_limiter,
                    self._config.rate_limit,
                    self._rate_limit_exclude_patterns,
                )
            )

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
        limiter: RateLimitGuard,
        config: RateLimitConfig,
        exclude_patterns: _NormalizedExcludePatterns,
    ) -> Callable[..., bool]:
        """Build a compiled request guard enforcing token-bucket rate limits.

        Requests without a usable client key share the empty key, which no
        forwarded hop can produce because empty hops are dropped.
        """
        key_header = config.key_header.lower() if config.key_header else None
        trusted_hops = config.trusted_proxy_hops
        retry_after = str(max(1, math.ceil(config.window_seconds / config.requests_per_window)))
        allow = limiter.allow
        matches_excluded = _matches_excluded_path
        forwarded_hop = _forwarded_hop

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
        find_cookie = _find_cookie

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
            hop = _forwarded_hop(request.headers.get_all("x-forwarded-for"), self._client_hops)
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


def collect_guard_security_keys(providers: Mapping[DependencyKey, Provider]) -> list[DependencyKey]:
    """Return the first non-seed security provider key consulted when evaluating security guards."""
    candidates: tuple[DependencyKey, ...] = (SecurityContext, "security_context", Principal, "principal")
    for key in candidates:
        provider = providers.get(key)
        if provider is not None and not provider.is_seed:
            return [key]
    return []
