"""SecurityPlugin wiring authentication, policies, guards, CSRF, rate limiting, headers, CLI, and DI."""

from __future__ import annotations

import hashlib
import inspect
import itertools
import logging
import math
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Annotated, Any, Final, cast

import anyio
import msgspec

from vertebra._vertebra import Request, Response
from vertebra.framework._exceptions import (
    NotAuthorizedException,
    ServiceUnavailableException,
    TooManyRequestsException,
)
from vertebra.framework._plugins import CLIPlugin, InitPlugin, ReceiveRoutePlugin
from vertebra.framework.di import Dependency, Provider, TypeDependency
from vertebra.framework.security._config import (
    IapConfig,
    JWKSConfig,
    RateLimitConfig,
    SecurityConfig,
    TokenCookieConfig,
    TokenRouteConfig,
)
from vertebra.framework.security._policy import (
    AUTH_OPT_KEY,
    RUNTIME_PLAN_OPT_KEY,
    Authenticated,
    AuthenticationMechanism,
    AuthenticationPolicy,
    ExcludePolicy,
    InvalidCredentials,
    MechanismPolicy,
    MechanismRequirement,
    OptionalPolicy,
    PublicPolicy,
    SecurityRuntimePlan,
    VerificationUnavailable,
    exclude,
    optional,
    public,
    required,
)
from vertebra.framework.security._principal import (
    AuthenticationEvidence,
    AuthorizationSnapshot,
    CredentialRestrictions,
    JWKSUnavailableError,
    NoCredentials,
    PermissionDeniedError,
    Principal,
    SecurityContext,
)
from vertebra.framework.security._surface import (
    _decode_request_raw_path,
    _find_cookie,
    _forwarded_hop,
    _matches_excluded_path,
    _normalize_exclude_patterns,
)
from vertebra.framework.security.csrf import CsrfMiddleware
from vertebra.framework.security.headers import (
    CSP_NONCE_MANAGED_STATE_KEY,
    SECURITY_HEADERS_OPT_KEY,
    SecurityHeadersConfig,
    _get_or_create_csp_nonce,
    build_security_headers_hook,
)
from vertebra.framework.security.jwt import JWKSVerifier, JWTAuthGuard
from vertebra.framework.security.rate_limit import RateLimitGuard, RateLimitStore
from vertebra.framework.security.revocation import AccessTokenRevocationStore, SecurityEpochStore
from vertebra.framework.security.sessions import SET_COOKIES_STATE_KEY
from vertebra.server._routing import make_handler_id as _make_handler_id
from vertebra.server._routing import normalize_path
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.type_guards import is_coroutine_callable

if TYPE_CHECKING:
    import click

    from vertebra.framework._app import Vertebra
    from vertebra.framework._config import AppConfig
    from vertebra.framework._router import Route
    from vertebra.framework.di import DependencyKey
    from vertebra.framework.security._surface import _NormalizedExcludePatterns
    from vertebra.framework.security.refresh_tokens import TokenPairService

__all__ = (
    "SecurityPlugin",
    "collect_guard_security_keys",
)


class SecurityPlugin(InitPlugin, ReceiveRoutePlugin, CLIPlugin):
    """Plugin wiring layered authentication policies, guards, CSRF, rate limiting, headers, CLI, and DI.

    The rate limiter, CSRF middleware, and header hooks are built once from the configuration,
    so an instance registered on several applications enforces and exposes the same objects on each.
    """

    __slots__ = (
        "_authorization_resolver_takes_request",
        "_before_send_hook",
        "_client_hops",
        "_config",
        "_csp_nonce_provider",
        "_csrf_exclude_patterns",
        "_csrf_middleware",
        "_exclude_patterns",
        "_guards",
        "_has_async_auth",
        "_has_session_capable",
        "_hmac_audience",
        "_hmac_issuer",
        "_iap_source",
        "_iap_sources",
        "_identity_request_type",
        "_identity_resolver_takes_request",
        "_jwks_audience",
        "_jwks_issuer",
        "_jwks_verifier",
        "_jwt_auth",
        "_lowered_headers_type",
        "_mechanisms",
        "_mechanisms_by_name",
        "_owns_iap_sources",
        "_owns_jwks_verifier",
        "_rate_limit_exclude_patterns",
        "_rate_limiter",
        "_resolved_binding_cookie",
        "_resolved_session_cookie",
        "_routes_by_app",
        "_routes_by_handler_id",
        "_security_context_provider",
        "_security_context_provider_takes_request",
        "_state_key",
        "_token_endpoint_paths",
        "_token_pairs",
        "_token_routes",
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
        token_pairs: TokenPairService | None = None,
        token_routes: TokenRouteConfig | None = None,
    ) -> None:
        """Initialize the security plugin with configuration, guards, and optional authentication sources.

        ``SecurityConfig.jwt_issuer`` and ``jwt_audience`` apply to ``jwt_auth``
        tokens when the guard has no issuer or audience of its own, and to
        ``jwks`` tokens in addition to the verifier's own checks.

        ``token_pairs`` registers the ``TokenPairService`` and its refresh-token
        service and store for dependency injection; ``token_routes`` additionally
        serves the built-in refresh and logout endpoints.

        Raises:
            ImproperConfigurationError: When ``token_routes`` is set without ``token_pairs``, or when
                ``token_pairs`` disagrees with the cookie, CSRF, revocation, or epoch configuration
                the verifiers use.
        """
        if token_routes is not None and token_pairs is None:
            msg = "SecurityPlugin token_routes requires token_pairs"
            raise ImproperConfigurationError(msg)
        self._config = config or SecurityConfig()
        self._token_pairs = token_pairs
        self._token_routes = token_routes
        self._token_endpoint_paths: tuple[str, ...] = (
            tuple(
                normalize_path(path)
                for path in (token_routes.refresh_path, token_routes.logout_path)
                if path is not None
            )
            if token_routes is not None
            else ()
        )
        self._guards = tuple(guards)
        self._jwt_auth = jwt_auth
        self._security_context_provider = security_context_provider
        self._state_key = state_key
        self._routes_by_app: dict[int, dict[int, Route]] = {}
        self._routes_by_handler_id: dict[int, Route] = {}
        self._csp_nonce_provider: Provider | None = None
        self._before_send_hook: Callable[[Response, Request], None] | None = None

        rate_limit = self._config.rate_limit
        self._rate_limiter: RateLimitGuard | None = (
            RateLimitGuard(
                capacity=rate_limit.effective_limit,
                refill_rate=rate_limit.effective_limit / rate_limit.window_seconds,
                max_keys=rate_limit.max_keys,
            )
            if rate_limit is not None and rate_limit.store is None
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
            self._jwks_verifier: JWKSVerifier | None = JWKSVerifier(
                resolved_jwks,
                revocation=self._config.revocation_store,
            )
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
        identity_mod: Any = None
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
        if self._iap_sources:
            if identity_mod is None:
                identity_mod = ensure_module("vertebra.agent.core.identity")
            self._identity_request_type: Any = identity_mod.IdentityRequest
            self._lowered_headers_type: Any = ensure_module("vertebra.agent.core.context").LoweredHeaders
        else:
            self._identity_request_type = None
            self._lowered_headers_type = None

        mechanisms: list[AuthenticationMechanism] = list(self._config.mechanisms)
        mech_names = {mech.name for mech in mechanisms}
        if (self._jwt_auth is not None or self._jwks_verifier is not None) and "bearer" not in mech_names:
            mechanisms.append(
                AuthenticationMechanism(
                    name="bearer",
                    authenticate=self._builtin_bearer_placeholder,
                    session_capable=False,
                    header_credential=True,
                    participates_by_default=True,
                )
            )
            mech_names.add("bearer")
        if (
            (self._jwt_auth is not None or self._jwks_verifier is not None)
            and self._config.token_cookies is not None
            and "jwt_cookie" not in mech_names
        ):
            mechanisms.append(
                AuthenticationMechanism(
                    name="jwt_cookie",
                    authenticate=self._builtin_cookie_jwt_placeholder,
                    session_capable=True,
                    header_credential=False,
                    participates_by_default=True,
                    security_scheme={
                        "type": "apiKey",
                        "in": "cookie",
                        "name": self._config.token_cookies.access_cookie_name,
                    },
                    security_scheme_name="CookieJWTAuth",
                    security_scheme_in="cookie",
                )
            )
            mech_names.add("jwt_cookie")
        for iap_name, _iap_header, _iap_src in self._iap_sources:
            if iap_name not in mech_names:
                mechanisms.append(
                    AuthenticationMechanism(
                        name=iap_name,
                        authenticate=self._builtin_iap_placeholder,
                        session_capable=False,
                        header_credential=True,
                        participates_by_default=True,
                    )
                )
                mech_names.add(iap_name)

        self._mechanisms: tuple[AuthenticationMechanism, ...] = tuple(mechanisms)
        self._mechanisms_by_name: dict[str, AuthenticationMechanism] = {mech.name: mech for mech in self._mechanisms}
        self._has_session_capable: bool = any(mech.session_capable for mech in self._mechanisms)

        self._resolved_session_cookie: str | None = self._config.session_cookie
        self._resolved_binding_cookie: str | None = self._config.binding_cookie

        self._identity_resolver_takes_request: bool = _resolver_takes_request(self._config.identity_resolver)
        self._authorization_resolver_takes_request: bool = _resolver_takes_request(self._config.authorization_resolver)
        self._security_context_provider_takes_request: bool = _provider_takes_request(self._security_context_provider)

        self._has_async_auth: bool = (
            self._jwks_verifier is not None
            or self._config.revocation_store is not None
            or self._config.epoch_store is not None
            or (self._jwt_auth is not None and self._jwt_auth.revocation is not None)
            or any(_is_async_callable(mech.authenticate) for mech in self._config.mechanisms)
            or _is_async_callable(self._config.identity_resolver)
            or _is_async_callable(self._config.authorization_resolver)
            or _is_async_callable(self._security_context_provider)
        )

        if token_pairs is not None:
            self._validate_token_pairs(token_pairs, token_routes)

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
        """Constructed process-local ``RateLimitGuard``, or None when disabled or backed by a shared store."""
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

    @property
    def token_cookies(self) -> TokenCookieConfig | None:
        """Configured ``TokenCookieConfig`` for HttpOnly cookie JWT transport, or None when disabled."""
        return self._config.token_cookies

    @property
    def epoch_store(self) -> SecurityEpochStore | None:
        """Configured ``SecurityEpochStore`` enforcing per-subject JWT ``se`` claims, or None when disabled."""
        return self._config.epoch_store

    @property
    def mechanisms(self) -> tuple[AuthenticationMechanism, ...]:
        """Registered and built-in ``AuthenticationMechanism`` entries in evaluation order."""
        return self._mechanisms

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        """Register security configuration, authentication providers, guards, CSRF, rate limiting, and headers."""
        if self._config.csrf_exempt_header_credentials and self._csrf_middleware is None:
            msg = "SecurityConfig.csrf_exempt_header_credentials=True requires CsrfConfig"
            raise ImproperConfigurationError(msg)

        if self._resolved_session_cookie is None:
            session_cfg = app_config.state.get("session_config")
            eff_cookie = getattr(session_cfg, "effective_cookie_name", None)
            if isinstance(eff_cookie, str) and eff_cookie:
                self._resolved_session_cookie = eff_cookie
        if self._resolve_session_cookie_on_ready not in app_config.on_app_ready:
            app_config.on_app_ready.append(self._resolve_session_cookie_on_ready)

        app_config.state[self._state_key] = self._config
        app_config.state["security_plugin"] = self
        app_config.dependencies.setdefault(
            SecurityConfig,
            Provider.value(self._config, key=SecurityConfig, scope="app"),
        )

        if self._config.revocation_store is not None:
            app_config.state["revocation_store"] = self._config.revocation_store
            app_config.dependencies.setdefault(
                AccessTokenRevocationStore,
                Provider.value(self._config.revocation_store, key=AccessTokenRevocationStore, scope="app"),
            )

        if self._config.epoch_store is not None:
            app_config.state["epoch_store"] = self._config.epoch_store
            app_config.dependencies.setdefault(
                SecurityEpochStore,
                Provider.value(self._config.epoch_store, key=SecurityEpochStore, scope="app"),
            )

        if self._config.token_cookies is not None:
            app_config.state["token_cookies"] = self._config.token_cookies
            app_config.dependencies.setdefault(
                TokenCookieConfig,
                Provider.value(self._config.token_cookies, key=TokenCookieConfig, scope="app"),
            )

        if self._config.rate_limit is not None:
            rl_cfg = self._config.rate_limit
            if rl_cfg.store is not None:
                app_config.state["rate_limit_store"] = rl_cfg.store
                app_config.dependencies.setdefault(
                    RateLimitStore,
                    Provider.value(rl_cfg.store, key=RateLimitStore, scope="app"),
                )
                app_config.guards.append(
                    self._make_async_rate_limit_guard(
                        rl_cfg.store,
                        rl_cfg,
                        self._rate_limit_exclude_patterns,
                    )
                )
            elif self._rate_limiter is not None:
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
                        rl_cfg,
                        self._rate_limit_exclude_patterns,
                    )
                )

        has_auth_source = (
            self._security_context_provider is not None
            or self._jwt_auth is not None
            or self._jwks_verifier is not None
            or self._iap_source is not None
            or bool(self._config.mechanisms)
        )
        app_config.guards.append(self._make_auth_policy_guard())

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

        if self._security_context_provider is not None:
            ctx_fn = (
                self._make_async_custom_context_provider()
                if _is_async_callable(self._security_context_provider)
                else self._make_sync_custom_context_provider()
            )
        elif has_auth_source and self._has_async_auth:
            ctx_fn = self._make_async_context_provider()
        elif has_auth_source:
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
        app_config.dependencies.setdefault(
            AuthorizationSnapshot,
            Provider(SecurityPlugin._authorization_from_security_context, key=AuthorizationSnapshot, scope="request"),
        )
        app_config.dependencies.setdefault(
            "authorization_snapshot",
            Provider(
                SecurityPlugin._authorization_from_security_context, key="authorization_snapshot", scope="request"
            ),
        )
        app_config.dependencies.setdefault(
            "current_user",
            Provider(SecurityPlugin._current_user_from_security_context, key="current_user", scope="request"),
        )
        if has_auth_source:
            app_config.dependencies.setdefault(
                Principal,
                Provider(SecurityPlugin._principal_from_security_context, key=Principal, scope="request"),
            )

        headers_cfg = self._config.headers
        if headers_cfg is not None and headers_cfg.csp is not None and headers_cfg.csp.nonce_directives:
            existing_nonce_dep = app_config.dependencies.get("csp_nonce")
            if existing_nonce_dep is not None and existing_nonce_dep is not self._csp_nonce_provider:
                msg = "Application config already owns the reserved 'csp_nonce' dependency"
                raise ImproperConfigurationError(msg)
            if self._csp_nonce_provider is None:
                self._csp_nonce_provider = Provider(_get_or_create_csp_nonce, key="csp_nonce", scope="request")
            app_config.dependencies["csp_nonce"] = self._csp_nonce_provider
            app_config.state["csp_nonce_managed"] = True
            app_config.guards.append(self._make_csp_nonce_guard())

        needs_before_send = (
            headers_cfg is not None
            or self._csrf_middleware is not None
            or self._has_session_capable
            or self._config.token_cookies is not None
        )
        if needs_before_send:
            if self._before_send_hook is None:
                self._before_send_hook = self._make_before_send_hook()
            if self._before_send_hook not in app_config.before_send:
                app_config.before_send.append(self._before_send_hook)

        if self._token_pairs is not None:
            ensure_module("vertebra.framework.security._token_endpoints").register_token_endpoints(
                app_config,
                service=self._token_pairs,
                routes=self._token_routes,
                client_key=self._client_key_for,
                verify_access=self._verify_access_principal,
                csrf=self._csrf_middleware is not None,
            )

        return app_config

    async def _resolve_connect_token_context(self, context: SecurityContext, request: Request) -> SecurityContext:
        """Re-resolve a connect-token ``SecurityContext`` through this plugin's identity hooks.

        With a ``security_context_provider``, the provider runs on the handshake request
        and its context replaces the token context; it must authenticate the token's
        subject. Otherwise ``identity_resolver`` and ``authorization_resolver`` run on the
        token principal, as they do for HTTP requests.

        Args:
            context: Context derived from the consumed connect token.
            request: Handshake request.

        Returns:
            The resolved context.

        Raises:
            NotAuthorizedException: The hooks reject the principal or resolve a different
                subject.
        """
        token_principal = context.principal
        subject = token_principal.subject if token_principal is not None else None
        if self._security_context_provider is not None:
            provided = await self._invoke_custom_context_provider_async(request)
            if not provided.is_authenticated or provided.principal is None or provided.principal.subject != subject:
                msg = "WebSocket connect token identity was not confirmed"
                raise NotAuthorizedException(msg)
            return msgspec.structs.replace(provided, restrictions=(*provided.restrictions, *context.restrictions))
        principal = await self._apply_identity_resolver_async(token_principal, request)
        if principal is None or not principal.is_authenticated:
            msg = "WebSocket connect token identity was not confirmed"
            raise NotAuthorizedException(msg)
        authorization = await self._apply_authorization_resolver_async(principal, request)
        return msgspec.structs.replace(context, principal=principal, authorization=authorization)

    def receive_route(self, route: Route) -> None:
        """Compile and validate the route-level ``SecurityRuntimePlan`` stored under ``RUNTIME_PLAN_OPT_KEY``."""
        if (
            self._token_endpoint_paths
            and route.name not in _TOKEN_ENDPOINT_ROUTE_NAMES
            and route.method.upper() in {"POST", "ANY"}
            and normalize_path(route.path) in self._token_endpoint_paths
        ):
            msg = (
                f"Route {route.method} {route.path} collides with a SecurityPlugin token_routes endpoint; "
                "change TokenRouteConfig or the route path"
            )
            raise ImproperConfigurationError(msg)
        handler_id = _make_handler_id(route.method, route.path)
        self._routes_by_handler_id[handler_id] = route

        if SECURITY_HEADERS_OPT_KEY in route.opt:
            hdr_override = route.opt[SECURITY_HEADERS_OPT_KEY]
            if not isinstance(hdr_override, (bool, SecurityHeadersConfig)):
                msg = (
                    f"Route {route.method} {route.path} opt[{SECURITY_HEADERS_OPT_KEY!r}] "
                    "must be a bool or SecurityHeadersConfig"
                )
                raise ImproperConfigurationError(msg)

        exclude_opt = bool(route.opt.get(self._config.exclude_opt_key))
        path_excluded = _matches_excluded_path(route.path, self._exclude_patterns)
        raw_auth = route.opt.get(AUTH_OPT_KEY, route.auth)
        if raw_auth is not None and not isinstance(raw_auth, AuthenticationPolicy):
            msg = (
                f"Route {route.method} {route.path} auth policy must be an AuthenticationPolicy, "
                f"got {type(raw_auth).__name__}"
            )
            raise ImproperConfigurationError(msg)

        if raw_auth is not None and not isinstance(raw_auth, ExcludePolicy) and (exclude_opt or path_excluded):
            msg = (
                f"Route {route.method} {route.path} cannot combine explicit auth policy "
                f"with exclusion ({self._config.exclude_opt_key!r} or exclude_paths)"
            )
            raise ImproperConfigurationError(msg)

        policy: AuthenticationPolicy
        if raw_auth is not None:
            policy = raw_auth
        elif exclude_opt or path_excluded:
            policy = exclude()
        elif self._config.require_default:
            policy = required()
        elif self._mechanisms:
            policy = optional(required())
        else:
            policy = public()

        alternatives = self._compile_alternatives(route, policy)

        if isinstance(policy, PublicPolicy) and policy.issue_csrf_cookie:
            if self._csrf_middleware is None:
                msg = f"public(issue_csrf_cookie=True) on {route.method} {route.path} requires CsrfConfig"
                raise ImproperConfigurationError(msg)
            if route.method.upper() not in _SAFE_CSRF_COOKIE_METHODS:
                msg = (
                    f"public(issue_csrf_cookie=True) on {route.method} {route.path} "
                    "is only permitted on GET, HEAD, or OPTIONS routes"
                )
                raise ImproperConfigurationError(msg)

        csrf_override: Any = route.opt.get("csrf_required")
        if csrf_override is not None and type(csrf_override) is not bool:
            msg = f"Route {route.method} {route.path} opt['csrf_required'] must be a bool"
            raise ImproperConfigurationError(msg)
        if csrf_override is True and self._csrf_middleware is None:
            msg = f"Route {route.method} {route.path} sets csrf_required=True without CsrfConfig"
            raise ImproperConfigurationError(msg)

        cookieless_opt: Any = route.opt.get("csrf_exempt_cookieless")
        if cookieless_opt is not None and type(cookieless_opt) is not bool:
            msg = f"Route {route.method} {route.path} opt['csrf_exempt_cookieless'] must be a bool"
            raise ImproperConfigurationError(msg)

        csrf_required, csrf_header_exempt = self._derive_csrf_plan(
            route,
            policy,
            alternatives,
            csrf_override=csrf_override,
        )
        plan = SecurityRuntimePlan(
            policy=policy,
            csrf_required=csrf_required,
            issue_csrf_cookie=isinstance(policy, PublicPolicy) and policy.issue_csrf_cookie,
            csrf_exempt_header_credentials=csrf_header_exempt,
            csrf_exempt_cookieless=cookieless_opt is True and csrf_required,
            alternatives=alternatives,
            policy_fingerprint=_fingerprint_policy(policy, alternatives),
            is_public=isinstance(policy, PublicPolicy),
            is_excluded=isinstance(policy, ExcludePolicy),
            is_optional=isinstance(policy, OptionalPolicy),
        )
        route.opt[RUNTIME_PLAN_OPT_KEY] = plan

    def on_cli_init(self, cli: click.Group) -> None:
        """Register the ``vtb security`` command group on the root Click CLI."""
        security_cli = ensure_module("vertebra.cli.security")
        security_cli.register_security_cli(cli)

    def _validate_token_pairs(self, service: TokenPairService, routes: TokenRouteConfig | None) -> None:
        """Reject a ``TokenPairService`` whose cookies or stores differ from what the verifiers read."""
        config = self._config
        if config.token_cookies != service.cookie_config and (service.cookie_config is not None or routes is not None):
            msg = "SecurityPlugin token_pairs.cookie_config must equal SecurityConfig.token_cookies"
            raise ImproperConfigurationError(msg)
        if routes is not None and config.token_cookies is not None:
            self._validate_token_route_cookies(routes, config.token_cookies)

        service_store = cast("object", service._revocation_store)
        if service_store is not None:
            verifier_stores: list[tuple[str, AccessTokenRevocationStore | None]] = []
            if self._jwt_auth is not None:
                verifier_stores.append(("jwt_auth", self._jwt_auth.revocation))
            if self._jwks_verifier is not None:
                verifier_stores.append(("jwks", self._jwks_verifier.revocation))
            for label, own_store in verifier_stores:
                consulted = config.revocation_store if config.revocation_store is not None else own_store
                if consulted is None:
                    msg = (
                        f"SecurityPlugin {label} ignores logout revocations: token_pairs.revocation_store is set "
                        "but the verifier consults no revocation store"
                    )
                    raise ImproperConfigurationError(msg)
                if consulted is not service_store:
                    msg = (
                        f"SecurityPlugin revocation store mismatch: token_pairs.revocation_store differs from "
                        f"the store {label} consults"
                    )
                    raise ImproperConfigurationError(msg)

        service_epoch_store = service.refresh_service.epoch_store
        if service_epoch_store is not None and service_epoch_store is not config.epoch_store:
            msg = (
                "SecurityPlugin epoch store mismatch: token_pairs.refresh_service.epoch_store must be "
                "SecurityConfig.epoch_store because JWT epoch checks read only SecurityConfig.epoch_store"
            )
            raise ImproperConfigurationError(msg)

        if routes is not None and self._jwt_auth is None and self._jwks_verifier is None and not config.mechanisms:
            msg = "SecurityPlugin token_routes need an access-token verifier (jwt_auth, jwks, or mechanisms)"
            raise ImproperConfigurationError(msg)

    def _validate_token_route_cookies(self, routes: TokenRouteConfig, cookies: TokenCookieConfig) -> None:
        """Reject cookie settings that keep token cookies away from the built-in endpoints or skip CSRF."""
        if self._config.csrf is None:
            msg = (
                "SecurityPlugin token_routes with SecurityConfig.token_cookies require SecurityConfig.csrf (CsrfConfig)"
            )
            raise ImproperConfigurationError(msg)
        for endpoint_path in self._token_endpoint_paths:
            if not _cookie_path_matches(cookies.effective_refresh_path, endpoint_path):
                msg = (
                    f"SecurityPlugin refresh cookie path {cookies.effective_refresh_path!r} does not cover "
                    f"token_routes path {endpoint_path!r}"
                )
                raise ImproperConfigurationError(msg)
        logout_path = self._token_endpoint_paths[1] if routes.logout_path is not None else None
        if logout_path is not None and not _cookie_path_matches(cookies.path, logout_path):
            msg = (
                f"SecurityPlugin access cookie path {cookies.path!r} does not cover "
                f"token_routes logout path {logout_path!r}"
            )
            raise ImproperConfigurationError(msg)

    def _client_key_for(self, request: Request) -> str:
        """Return the trusted client IP used as the refresh rate-limit key."""
        _headers, client_ip, _excluded, _raw_path = self._read_request_context(request)
        return client_ip

    async def _verify_access_principal(self, request: Request) -> Principal[Any] | None:
        """Return the principal of a valid Bearer or access-cookie token, or ``None`` when none verifies."""
        headers, _client_ip, _excluded, _raw_path = self._read_request_context(request)
        bearer = await self._authenticate_bearer_async(headers, excluded=True)
        if isinstance(bearer, Authenticated):
            return bearer.principal
        cookie = await self._authenticate_cookie_jwt_async(request, excluded=True)
        if isinstance(cookie, Authenticated):
            return cookie.principal
        return None

    def _resolve_session_cookie_on_ready(self, app: Vertebra) -> None:
        """Index app routes for multi-app isolation and resolve the active session cookie name."""
        self._routes_by_app[id(app)] = {
            _make_handler_id(route.method, route.path): route for route in (*app.routes, *app.websocket_routes)
        }
        if self._config.session_cookie is not None:
            return
        session_cfg = app.state.get("session_config")
        eff_cookie = getattr(session_cfg, "effective_cookie_name", None)
        if isinstance(eff_cookie, str) and eff_cookie:
            self._resolved_session_cookie = eff_cookie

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

    def _plan_for_request(self, request: Request) -> SecurityRuntimePlan | None:
        return self._runtime_plan(getattr(request, "app", None), request.handler_id)

    def _runtime_plan(self, app: Vertebra | None, route_handler_id: int) -> SecurityRuntimePlan | None:
        """Return the security plan this plugin compiled for a route.

        Args:
            app: Application that registered the route.
            route_handler_id: Handler ID of the route.

        Returns:
            The compiled plan, or ``None`` when the plugin has not seen the route.
        """
        route = self._route_for(app, route_handler_id)
        raw_plan = route.opt.get(RUNTIME_PLAN_OPT_KEY) if route is not None else None
        return raw_plan if isinstance(raw_plan, SecurityRuntimePlan) else None

    def _route_for_request(self, request: Request) -> Route | None:
        return self._route_for(getattr(request, "app", None), request.handler_id)

    def _route_for(self, app: Vertebra | None, route_handler_id: int) -> Route | None:
        app_routes = self._routes_by_app.get(id(app)) if app is not None else None
        route = app_routes.get(route_handler_id) if app_routes is not None else None
        return route if route is not None else self._routes_by_handler_id.get(route_handler_id)

    def _compile_alternatives(
        self,
        route: Route,
        policy: AuthenticationPolicy,
    ) -> tuple[tuple[MechanismRequirement, ...], ...]:
        inner: MechanismPolicy | None
        if isinstance(policy, MechanismPolicy):
            inner = policy
        elif isinstance(policy, OptionalPolicy):
            inner = policy.policy
        else:
            return ()

        for req in inner.requirements:
            if req.name not in self._mechanisms_by_name:
                msg = f"Unknown authentication mechanism {req.name!r} on route {route.method} {route.path}"
                raise ImproperConfigurationError(msg)

        if not inner.requirements:
            defaults = [mech for mech in self._mechanisms if mech.participates_by_default]
            return tuple((MechanismRequirement(name=mech.name),) for mech in defaults)
        if inner.mode == "any_of":
            return tuple((req,) for req in inner.requirements)
        if inner.mode in ("required", "all_of"):
            return (inner.requirements,)
        return tuple(itertools.combinations(inner.requirements, inner.minimum))

    def _derive_csrf_plan(
        self,
        route: Route,
        policy: AuthenticationPolicy,
        alternatives: tuple[tuple[MechanismRequirement, ...], ...],
        *,
        csrf_override: bool | None,
    ) -> tuple[bool, bool]:
        if self._csrf_middleware is None:
            return False, False

        if route.opt.get("exclude_from_csrf"):
            return False, False

        if _matches_excluded_path(route.path, self._csrf_exclude_patterns) and csrf_override is not True:
            return False, False

        if isinstance(policy, ExcludePolicy):
            return (True, False) if csrf_override is not False else (False, False)

        if isinstance(policy, PublicPolicy):
            if policy.issue_csrf_cookie and csrf_override is not False:
                return True, False
            return (True, False) if csrf_override is True else (False, False)

        has_session_alternative = any(
            self._mechanisms_by_name[req.name].session_capable
            for alt in alternatives
            for req in alt
            if req.name in self._mechanisms_by_name
        )
        header_only_alternative = any(
            bool(alt)
            and all(
                req.name in self._mechanisms_by_name and self._mechanisms_by_name[req.name].header_credential
                for req in alt
            )
            for alt in alternatives
        )

        derived = has_session_alternative if self._has_session_capable else True

        effective = derived if csrf_override is None else csrf_override
        method_upper = route.method.upper()
        header_exempt = bool(
            effective
            and csrf_override is None
            and self._config.csrf_exempt_header_credentials
            and header_only_alternative
            and method_upper not in self._csrf_middleware.config.safe_methods
        )
        return effective, header_exempt

    def _make_before_send_hook(self) -> Callable[[Response, Request], None]:
        headers_hook = (
            build_security_headers_hook(self._config.headers, self._route_for_request)
            if self._config.headers is not None
            else None
        )
        csrf_mw = self._csrf_middleware
        plan_lookup = self._plan_for_request

        def security_before_send(response: Response, request: Request) -> None:
            if headers_hook is not None:
                headers_hook(response, request)
            if csrf_mw is not None:
                plan = plan_lookup(request)
                if plan is not None and plan.issue_csrf_cookie and request.method.upper() in _SAFE_CSRF_COOKIE_METHODS:
                    token = csrf_mw.generate_token()
                    response.append_header("set-cookie", csrf_mw.build_cookie_header(token))
            pending_cookies = request.state.pop(SET_COOKIES_STATE_KEY, None)
            if isinstance(pending_cookies, list):
                for cookie_header in pending_cookies:
                    response.append_header("set-cookie", cookie_header)

        return security_before_send

    def _make_rate_limit_guard(
        self,
        limiter: RateLimitGuard,
        config: RateLimitConfig,
        exclude_patterns: _NormalizedExcludePatterns,
    ) -> Callable[..., bool]:
        """Build a compiled synchronous request guard enforcing token-bucket rate limits."""
        key_extractor = config.key_extractor
        key_header = config.key_header.lower() if config.key_header else None
        trusted_hops = config.trusted_proxy_hops
        retry_after = str(max(1, math.ceil(config.window_seconds / config.effective_limit)))
        allow = limiter.allow
        matches_excluded = _matches_excluded_path
        forwarded_hop = _forwarded_hop

        def enforce_rate_limit(request: Request | None = None) -> bool:
            if request is None or matches_excluded(request.path, exclude_patterns):
                return True
            client_key: str | None = None
            if key_extractor is not None:
                client_key = key_extractor(request)
            elif key_header is not None:
                client_key = forwarded_hop(request.headers.get_all(key_header), trusted_hops)
                if client_key is None and request.client is not None and request.client[0]:
                    client_key = request.client[0]
            elif request.client is not None and request.client[0]:
                client_key = request.client[0]
            if not allow(client_key or ""):
                raise TooManyRequestsException(
                    "Rate limit exceeded",
                    headers={"Retry-After": retry_after},
                )
            return True

        cast("Any", enforce_rate_limit).__vertebra_internal_security_guard__ = True
        return enforce_rate_limit

    def _make_async_rate_limit_guard(
        self,
        store: RateLimitStore,
        config: RateLimitConfig,
        exclude_patterns: _NormalizedExcludePatterns,
    ) -> Callable[..., Any]:
        """Build an async request guard enforcing shared ``RateLimitStore`` budgets with fail-closed semantics."""
        key_extractor = config.key_extractor
        key_header = config.key_header.lower() if config.key_header else None
        trusted_hops = config.trusted_proxy_hops
        limit = config.effective_limit
        window_seconds = config.window_seconds
        fail_closed = config.fail_closed
        matches_excluded = _matches_excluded_path
        forwarded_hop = _forwarded_hop

        async def enforce_rate_limit_async(request: Request | None = None) -> bool:
            if request is None or matches_excluded(request.path, exclude_patterns):
                return True
            client_key: str | None = None
            if key_extractor is not None:
                client_key = key_extractor(request)
            elif key_header is not None:
                client_key = forwarded_hop(request.headers.get_all(key_header), trusted_hops)
                if client_key is None and request.client is not None and request.client[0]:
                    client_key = request.client[0]
            elif request.client is not None and request.client[0]:
                client_key = request.client[0]
            try:
                decision = await store.hit(client_key or "", limit=limit, window_seconds=window_seconds)
            except Exception as exc:
                _logger.exception("Shared rate-limit store failure")
                if fail_closed:
                    msg = "Rate limit backend unavailable"
                    raise ServiceUnavailableException(msg) from exc
                return True
            if not decision.allowed:
                retry_str = str(decision.retry_after if decision.retry_after is not None else 1)
                raise TooManyRequestsException(
                    "Rate limit exceeded",
                    headers={"Retry-After": retry_str},
                )
            return True

        cast("Any", enforce_rate_limit_async).__vertebra_internal_security_guard__ = True
        return enforce_rate_limit_async

    def _make_csp_nonce_guard(self) -> Callable[..., bool]:
        """Build a lightweight internal guard populating ``request.state['csp_nonce']`` before handler execution."""
        route_lookup = self._route_for_request

        def populate_csp_nonce(request: Request | None = None) -> bool:
            if request is None:
                return True
            route = route_lookup(request)
            override = route.opt.get(SECURITY_HEADERS_OPT_KEY) if route is not None else None
            if override is False:
                return True
            if isinstance(override, SecurityHeadersConfig) and (
                override.csp is None or not override.csp.nonce_directives
            ):
                return True
            _get_or_create_csp_nonce(request)
            request.state[CSP_NONCE_MANAGED_STATE_KEY] = True
            return True

        cast("Any", populate_csp_nonce).__vertebra_internal_security_guard__ = True
        return populate_csp_nonce

    def _make_auth_policy_guard(self) -> Callable[..., Any]:
        """Build a sync or async route guard enforcing compiled authentication policies before CSRF and user guards."""
        plan_lookup = self._plan_for_request

        if self._has_async_auth:

            async def enforce_auth_async(request: Request | None = None) -> bool:
                if request is None:
                    return True
                plan = plan_lookup(request)
                if plan is not None and (plan.is_excluded or plan.is_public):
                    return True
                if self._security_context_provider is not None:
                    ctx = await self._resolve_custom_context_async(request)
                else:
                    ctx = await self._resolve_context_async(request)
                if plan is not None and not plan.is_optional and not ctx.is_authenticated:
                    raise NotAuthorizedException("Authentication required", headers=self._challenge_headers())
                return True

            cast("Any", enforce_auth_async).__vertebra_internal_security_guard__ = True
            return enforce_auth_async

        def enforce_auth_sync(request: Request | None = None) -> bool:
            if request is None:
                return True
            plan = plan_lookup(request)
            if plan is not None and (plan.is_excluded or plan.is_public):
                return True
            if self._security_context_provider is not None:
                ctx = self._resolve_custom_context_sync(request)
            else:
                ctx = self._resolve_context_sync(request)
            if plan is not None and not plan.is_optional and not ctx.is_authenticated:
                raise NotAuthorizedException("Authentication required", headers=self._challenge_headers())
            return True

        cast("Any", enforce_auth_sync).__vertebra_internal_security_guard__ = True
        return enforce_auth_sync

    def _make_csrf_guard(
        self,
        middleware: CsrfMiddleware,
        exclude_patterns: _NormalizedExcludePatterns,
    ) -> Callable[..., bool]:
        """Build a compiled request guard enforcing policy-driven signed double-submit CSRF tokens."""
        config = middleware.config
        safe_methods = config.safe_methods
        header_name = config.header_name.lower()
        cookie_name = config.cookie_name
        verify_tokens = middleware.verify_tokens
        matches_excluded = _matches_excluded_path
        find_cookie = _find_cookie
        plan_lookup = self._plan_for_request
        can_exempt = self._can_exempt_header_csrf
        parse_cookie_names = _parse_cookie_names
        has_security_cookie = self._request_has_any_security_cookie

        def enforce_csrf(request: Request | None = None) -> bool:
            if request is None or request.method.upper() in safe_methods:
                return True
            plan = plan_lookup(request)
            if plan is None:
                if matches_excluded(request.path, exclude_patterns):
                    return True
            else:
                if not plan.csrf_required:
                    return True
                if plan.csrf_exempt_header_credentials and can_exempt(request):
                    return True
                if plan.csrf_exempt_cookieless:
                    cookie_lines = request.headers.get_all("cookie")
                    if len(cookie_lines) <= 1 and not has_security_cookie(parse_cookie_names(cookie_lines)):
                        return True
            headers = request.headers
            cookie_token = find_cookie(headers.get_all("cookie"), cookie_name)
            if not verify_tokens(headers.get(header_name), cookie_token):
                raise PermissionDeniedError("CSRF token missing or invalid")
            return True

        cast("Any", enforce_csrf).__vertebra_internal_security_guard__ = True
        return enforce_csrf

    def _can_exempt_header_csrf(self, request: Request) -> bool:
        """Enforce all 5 runtime invariants for ``csrf_exempt_header_credentials``."""
        ctx = request.state.get(_SECURITY_CONTEXT_STATE_KEY)
        if not isinstance(ctx, SecurityContext) or not ctx.is_authenticated or not ctx.evidence:
            return False

        if bool(request.state.get("session")):
            return False

        cookie_lines = request.headers.get_all("cookie")
        if len(cookie_lines) > 1:
            return False

        present_cookies = _parse_cookie_names(cookie_lines)
        if self._request_has_any_security_cookie(present_cookies):
            return False

        presented = request.state.get(_PRESENTED_MECHANISMS_STATE_KEY)
        if not isinstance(presented, frozenset) or not presented:
            return False
        for mech_name in presented:
            mech = self._mechanisms_by_name.get(mech_name)
            if mech is None or not mech.header_credential:
                return False
        for ev in ctx.evidence:
            mech = self._mechanisms_by_name.get(ev.mechanism)
            if mech is None or not mech.header_credential:
                return False
        return True

    def _request_has_any_security_cookie(self, present_cookies: frozenset[str]) -> bool:
        if not present_cookies:
            return False
        security_cookies = self._security_cookie_names()
        if not security_cookies.isdisjoint(present_cookies):
            return True
        session_prefixes: set[str] = set()
        if self._resolved_session_cookie is not None:
            session_prefixes.add(f"{self._resolved_session_cookie}-")
        for mech in self._mechanisms:
            if not mech.session_capable:
                continue
            for candidate in (mech, getattr(mech.authenticate, "__self__", None)):
                if candidate is None:
                    continue
                for attr in ("session_cookie_name", "session_cookie"):
                    cookie_val = getattr(candidate, attr, None)
                    if isinstance(cookie_val, str) and cookie_val:
                        session_prefixes.add(f"{cookie_val}-")
        return any(name.startswith(prefix) for prefix in session_prefixes for name in present_cookies)

    def _security_cookie_names(self) -> frozenset[str]:
        names: set[str] = set()
        if self._csrf_middleware is not None:
            names.add(self._csrf_middleware.config.cookie_name)
        if self._resolved_session_cookie is not None:
            names.add(self._resolved_session_cookie)
        if self._resolved_binding_cookie is not None:
            names.add(self._resolved_binding_cookie)
        if self._config.token_cookies is not None:
            names.add(self._config.token_cookies.access_cookie_name)
            names.add(self._config.token_cookies.refresh_cookie_name)
        for mech in self._mechanisms:
            if mech.security_scheme_in == "cookie" and isinstance(mech.security_scheme, Mapping):
                scheme_name = mech.security_scheme.get("name")
                if isinstance(scheme_name, str) and scheme_name:
                    names.add(scheme_name)
            for candidate in (mech, getattr(mech.authenticate, "__self__", None)):
                if candidate is None:
                    continue
                for attr in ("session_cookie_name", "session_cookie", "binding_cookie_name", "binding_cookie"):
                    cookie_val = getattr(candidate, attr, None)
                    if isinstance(cookie_val, str) and cookie_val:
                        names.add(cookie_val)
                binding_cfg = getattr(candidate, "binding", None)
                binding_name = getattr(binding_cfg, "cookie_name", None)
                if isinstance(binding_name, str) and binding_name:
                    names.add(binding_name)
                cfg = getattr(candidate, "config", None)
                cfg_cookie = getattr(cfg, "cookie_name", None)
                if isinstance(cfg_cookie, str) and cfg_cookie:
                    names.add(cfg_cookie)
        return frozenset(names)

    def _make_sync_custom_context_provider(self) -> Callable[..., SecurityContext]:
        """Build a synchronous request SecurityContext provider backed by ``security_context_provider``."""

        def resolve_custom_security_context(request: Request | None = None) -> SecurityContext:
            if request is None:
                return self._invoke_custom_context_provider_sync(None)
            return self._resolve_custom_context_sync(request)

        return resolve_custom_security_context

    def _make_async_custom_context_provider(self) -> Callable[..., Any]:
        """Build an asynchronous request SecurityContext provider backed by ``security_context_provider``."""

        async def resolve_custom_security_context_async(request: Request | None = None) -> SecurityContext:
            if request is None:
                return await self._invoke_custom_context_provider_async(None)
            return await self._resolve_custom_context_async(request)

        return resolve_custom_security_context_async

    def _invoke_custom_context_provider_sync(self, request: Request | None) -> SecurityContext:
        provider = self._security_context_provider
        if provider is None:
            return SecurityContext(principal=None)
        raw = provider(request) if self._security_context_provider_takes_request else provider()
        return raw if isinstance(raw, SecurityContext) else SecurityContext(principal=None)

    async def _invoke_custom_context_provider_async(self, request: Request | None) -> SecurityContext:
        provider = self._security_context_provider
        if provider is None:
            return SecurityContext(principal=None)
        raw = provider(request) if self._security_context_provider_takes_request else provider()
        if inspect.isawaitable(raw):
            raw = await raw
        return raw if isinstance(raw, SecurityContext) else SecurityContext(principal=None)

    def _resolve_custom_context_sync(self, request: Request) -> SecurityContext:
        cached = request.state.get(_SECURITY_CONTEXT_STATE_KEY)
        if isinstance(cached, SecurityContext):
            return cached
        ctx = self._invoke_custom_context_provider_sync(request)
        request.state[_SECURITY_CONTEXT_STATE_KEY] = ctx
        return ctx

    async def _resolve_custom_context_async(self, request: Request) -> SecurityContext:
        cached = request.state.get(_SECURITY_CONTEXT_STATE_KEY)
        if isinstance(cached, SecurityContext):
            return cached
        ctx = await self._invoke_custom_context_provider_async(request)
        request.state[_SECURITY_CONTEXT_STATE_KEY] = ctx
        return ctx

    def _make_sync_context_provider(self) -> Callable[..., SecurityContext]:
        """Build a synchronous request SecurityContext provider backed by JWTAuthGuard, IAP, or sync mechanisms."""

        def resolve_security_context(request: Request | None = None) -> SecurityContext:
            if request is None:
                return SecurityContext()
            return self._resolve_context_sync(request)

        return resolve_security_context

    def _make_async_context_provider(self) -> Callable[..., Any]:
        """Build an asynchronous request SecurityContext provider backed by JWKS, JWT, IAP, or async mechanisms."""

        async def resolve_security_context_async(request: Request | None = None) -> SecurityContext:
            if request is None:
                return SecurityContext()
            return await self._resolve_context_async(request)

        return resolve_security_context_async

    def _resolve_context_sync(self, request: Request) -> SecurityContext:
        cached = request.state.get(_SECURITY_CONTEXT_STATE_KEY)
        if isinstance(cached, SecurityContext):
            return cached
        headers, client_ip, excluded, raw_path = self._read_request_context(request)
        plan = self._plan_for_request(request)
        if plan is not None and (plan.is_excluded or plan.is_public):
            ctx = SecurityContext(principal=None, client_ip=client_ip, headers=headers)
            request.state[_SECURITY_CONTEXT_STATE_KEY] = ctx
            return ctx
        if (
            self._config.mechanisms
            or self._config.token_cookies is not None
            or (plan is not None and plan.alternatives)
        ):
            principal, evidence, restrictions = self._evaluate_mechanisms_sync(
                request,
                headers=headers,
                excluded=excluded,
                raw_path=raw_path,
                plan=plan,
            )
        else:
            principal = self._resolve_principal_sync(headers, excluded, raw_path)
            evidence = self._synthetic_evidence(principal, headers)
            restrictions = ()
        principal = self._apply_identity_resolver_sync(principal, request)
        authorization = self._apply_authorization_resolver_sync(principal, request)
        ctx = SecurityContext(
            principal=principal,
            client_ip=client_ip,
            headers=headers,
            authorization=authorization,
            evidence=evidence,
            restrictions=restrictions,
        )
        request.state[_SECURITY_CONTEXT_STATE_KEY] = ctx
        return ctx

    async def _resolve_context_async(self, request: Request) -> SecurityContext:
        cached = request.state.get(_SECURITY_CONTEXT_STATE_KEY)
        if isinstance(cached, SecurityContext):
            return cached
        headers, client_ip, excluded, raw_path = self._read_request_context(request)
        plan = self._plan_for_request(request)
        if plan is not None and (plan.is_excluded or plan.is_public):
            ctx = SecurityContext(principal=None, client_ip=client_ip, headers=headers)
            request.state[_SECURITY_CONTEXT_STATE_KEY] = ctx
            return ctx
        if (
            self._config.mechanisms
            or self._config.token_cookies is not None
            or (plan is not None and plan.alternatives)
        ):
            principal, evidence, restrictions = await self._evaluate_mechanisms_async(
                request,
                headers=headers,
                excluded=excluded,
                raw_path=raw_path,
                plan=plan,
            )
        else:
            principal = await self._resolve_principal_async(headers, excluded, raw_path)
            evidence = self._synthetic_evidence(principal, headers)
            restrictions = ()
        principal = await self._apply_identity_resolver_async(principal, request)
        authorization = await self._apply_authorization_resolver_async(principal, request)
        ctx = SecurityContext(
            principal=principal,
            client_ip=client_ip,
            headers=headers,
            authorization=authorization,
            evidence=evidence,
            restrictions=restrictions,
        )
        request.state[_SECURITY_CONTEXT_STATE_KEY] = ctx
        return ctx

    def _evaluate_mechanisms_sync(
        self,
        request: Request,
        *,
        headers: dict[str, str],
        excluded: bool,
        raw_path: str | None,
        plan: SecurityRuntimePlan | None,
    ) -> tuple[Principal[Any] | None, tuple[AuthenticationEvidence, ...], tuple[CredentialRestrictions, ...]]:
        alternatives = (
            plan.alternatives
            if plan is not None and plan.alternatives
            else tuple((MechanismRequirement(name=m.name),) for m in self._mechanisms if m.participates_by_default)
        )
        participant_names = _ordered_participant_names(alternatives, self._mechanisms)
        outcomes: dict[str, Authenticated[Any] | InvalidCredentials | NoCredentials] = {}
        presented: set[str] = set()
        any_invalid = False

        for name in participant_names:
            mech = self._mechanisms_by_name.get(name)
            if mech is None:
                continue
            outcome = self._run_mechanism_sync(mech, request, headers=headers, excluded=excluded, raw_path=raw_path)
            if isinstance(outcome, VerificationUnavailable):
                hdrs = {"Retry-After": str(outcome.retry_after)} if outcome.retry_after is not None else None
                raise ServiceUnavailableException(
                    outcome.detail or "Authentication verification unavailable", headers=hdrs
                )
            if isinstance(outcome, Authenticated):
                presented.add(name)
                outcomes[name] = outcome
            elif isinstance(outcome, InvalidCredentials):
                presented.add(name)
                any_invalid = True
                outcomes[name] = outcome
            else:
                outcomes[name] = NoCredentials()

        request.state[_PRESENTED_MECHANISMS_STATE_KEY] = frozenset(presented)
        return self._select_alternative(alternatives, outcomes, any_invalid=any_invalid, excluded=excluded, plan=plan)

    async def _evaluate_mechanisms_async(
        self,
        request: Request,
        *,
        headers: dict[str, str],
        excluded: bool,
        raw_path: str | None,
        plan: SecurityRuntimePlan | None,
    ) -> tuple[Principal[Any] | None, tuple[AuthenticationEvidence, ...], tuple[CredentialRestrictions, ...]]:
        alternatives = (
            plan.alternatives
            if plan is not None and plan.alternatives
            else tuple((MechanismRequirement(name=m.name),) for m in self._mechanisms if m.participates_by_default)
        )
        participant_names = _ordered_participant_names(alternatives, self._mechanisms)
        outcomes: dict[str, Authenticated[Any] | InvalidCredentials | NoCredentials] = {}
        presented: set[str] = set()
        any_invalid = False

        for name in participant_names:
            mech = self._mechanisms_by_name.get(name)
            if mech is None:
                continue
            outcome = await self._run_mechanism_async(
                mech,
                request,
                headers=headers,
                excluded=excluded,
                raw_path=raw_path,
            )
            if isinstance(outcome, VerificationUnavailable):
                hdrs = {"Retry-After": str(outcome.retry_after)} if outcome.retry_after is not None else None
                raise ServiceUnavailableException(
                    outcome.detail or "Authentication verification unavailable", headers=hdrs
                )
            if isinstance(outcome, Authenticated):
                presented.add(name)
                outcomes[name] = outcome
            elif isinstance(outcome, InvalidCredentials):
                presented.add(name)
                any_invalid = True
                outcomes[name] = outcome
            else:
                outcomes[name] = NoCredentials()

        request.state[_PRESENTED_MECHANISMS_STATE_KEY] = frozenset(presented)
        return self._select_alternative(alternatives, outcomes, any_invalid=any_invalid, excluded=excluded, plan=plan)

    def _run_mechanism_sync(
        self,
        mech: AuthenticationMechanism,
        request: Request,
        *,
        headers: dict[str, str],
        excluded: bool,
        raw_path: str | None,
    ) -> Authenticated[Any] | InvalidCredentials | NoCredentials | VerificationUnavailable:
        if mech.authenticate is self._builtin_bearer_placeholder:
            return self._authenticate_bearer_sync(headers, excluded)
        if mech.authenticate is self._builtin_cookie_jwt_placeholder:
            return self._authenticate_cookie_jwt_sync(request, excluded)
        if mech.authenticate is self._builtin_iap_placeholder:
            return self._authenticate_iap_by_name(mech.name, headers, excluded, raw_path)
        try:
            raw = mech.authenticate(request)
        except NoCredentials:
            return NoCredentials()
        except NotAuthorizedException as exc:
            return InvalidCredentials(detail=str(exc))
        except ServiceUnavailableException:
            raise
        return _normalize_mechanism_result(raw, mech.name)

    async def _run_mechanism_async(
        self,
        mech: AuthenticationMechanism,
        request: Request,
        *,
        headers: dict[str, str],
        excluded: bool,
        raw_path: str | None,
    ) -> Authenticated[Any] | InvalidCredentials | NoCredentials | VerificationUnavailable:
        if mech.authenticate is self._builtin_bearer_placeholder:
            return await self._authenticate_bearer_async(headers, excluded)
        if mech.authenticate is self._builtin_cookie_jwt_placeholder:
            return await self._authenticate_cookie_jwt_async(request, excluded)
        if mech.authenticate is self._builtin_iap_placeholder:
            iap_entry = next((entry for entry in self._iap_sources if entry[0] == mech.name), None)
            if iap_entry is None or iap_entry[1] not in headers:
                return NoCredentials()
            return await anyio.to_thread.run_sync(
                self._authenticate_iap_by_name, mech.name, headers, excluded, raw_path
            )
        try:
            raw = mech.authenticate(request)
            if inspect.isawaitable(raw):
                raw = await raw
        except NoCredentials:
            return NoCredentials()
        except NotAuthorizedException as exc:
            return InvalidCredentials(detail=str(exc))
        except ServiceUnavailableException:
            raise
        return _normalize_mechanism_result(raw, mech.name)

    def _authenticate_bearer_sync(
        self,
        headers: dict[str, str],
        excluded: bool,
    ) -> Authenticated[Principal[Any]] | InvalidCredentials | NoCredentials:
        if self._config.epoch_store is not None:
            msg = "SecurityPlugin with epoch_store configured requires async authentication"
            raise ImproperConfigurationError(msg)
        auth_header = headers.get("authorization")
        if not auth_header:
            return NoCredentials()
        guard = self._jwt_auth
        if guard is None:
            return NoCredentials()
        try:
            authenticated = guard.verify_header(auth_header, issuer=self._hmac_issuer, audience=self._hmac_audience)
        except (ValueError, NotAuthorizedException):
            return NoCredentials() if excluded else InvalidCredentials(detail="Invalid authentication credentials")
        if authenticated is None:
            return NoCredentials()
        principal = Principal.from_jwt(authenticated)
        return Authenticated(
            principal=principal,
            evidence=AuthenticationEvidence(mechanism="bearer", slot="authorization.bearer"),
        )

    async def _authenticate_bearer_async(
        self,
        headers: dict[str, str],
        excluded: bool,
    ) -> Authenticated[Principal[Any]] | InvalidCredentials | NoCredentials:
        auth_header = headers.get("authorization")
        if not auth_header:
            return NoCredentials()
        jwks_rejection: Exception | None = None
        if self._jwks_verifier is not None:
            try:
                authenticated = await self._jwks_verifier.verify_header(
                    auth_header,
                    issuer=self._jwks_issuer,
                    audience=self._jwks_audience,
                    revocation=self._config.revocation_store,
                )
                if authenticated is not None:
                    principal = Principal.from_jwt(authenticated)
                    if not await self._verify_security_epoch_async(principal):
                        return (
                            NoCredentials()
                            if excluded
                            else InvalidCredentials(detail="Invalid authentication credentials")
                        )
                    return Authenticated(
                        principal=principal,
                        evidence=AuthenticationEvidence(mechanism="bearer", slot="authorization.bearer"),
                    )
            except (JWKSUnavailableError, ServiceUnavailableException):
                raise
            except NotAuthorizedException as exc:
                if self._jwt_auth is None:
                    return NoCredentials() if excluded else InvalidCredentials(detail=str(exc))
                jwks_rejection = exc
            except ValueError as exc:
                jwks_rejection = exc

        if self._jwt_auth is not None:
            try:
                if self._jwt_auth.revocation is not None or self._config.revocation_store is not None:
                    authenticated = await self._jwt_auth.verify_header_async(
                        auth_header,
                        issuer=self._hmac_issuer,
                        audience=self._hmac_audience,
                        revocation=self._config.revocation_store,
                    )
                else:
                    authenticated = self._jwt_auth.verify_header(
                        auth_header,
                        issuer=self._hmac_issuer,
                        audience=self._hmac_audience,
                    )
                if authenticated is not None:
                    principal = Principal.from_jwt(authenticated)
                    if not await self._verify_security_epoch_async(principal):
                        return (
                            NoCredentials()
                            if excluded
                            else InvalidCredentials(detail="Invalid authentication credentials")
                        )
                    return Authenticated(
                        principal=principal,
                        evidence=AuthenticationEvidence(mechanism="bearer", slot="authorization.bearer"),
                    )
            except ServiceUnavailableException:
                raise
            except (ValueError, NotAuthorizedException):
                return NoCredentials() if excluded else InvalidCredentials(detail="Invalid authentication credentials")

        if jwks_rejection is not None and not excluded:
            return InvalidCredentials(detail="Invalid authentication credentials")
        return NoCredentials()

    def _authenticate_cookie_jwt_sync(
        self,
        request: Request,
        excluded: bool,
    ) -> Authenticated[Principal[Any]] | InvalidCredentials | NoCredentials:
        if self._config.epoch_store is not None:
            msg = "SecurityPlugin with epoch_store configured requires async authentication"
            raise ImproperConfigurationError(msg)
        token_cookies = self._config.token_cookies
        if token_cookies is None:
            return NoCredentials()
        raw_token = _find_cookie(request.headers.get_all("cookie"), token_cookies.access_cookie_name)
        if not raw_token:
            return NoCredentials()
        guard = self._jwt_auth
        if guard is None:
            return NoCredentials()
        try:
            authenticated = guard.verify_token(raw_token, issuer=self._hmac_issuer, audience=self._hmac_audience)
        except (ValueError, NotAuthorizedException):
            return NoCredentials() if excluded else InvalidCredentials(detail="Invalid authentication credentials")
        principal = Principal.from_jwt(authenticated)
        return Authenticated(
            principal=principal,
            evidence=AuthenticationEvidence(mechanism="jwt_cookie", slot="cookie"),
        )

    async def _authenticate_cookie_jwt_async(
        self,
        request: Request,
        excluded: bool,
    ) -> Authenticated[Principal[Any]] | InvalidCredentials | NoCredentials:
        token_cookies = self._config.token_cookies
        if token_cookies is None:
            return NoCredentials()
        raw_token = _find_cookie(request.headers.get_all("cookie"), token_cookies.access_cookie_name)
        if not raw_token:
            return NoCredentials()
        jwks_rejection: Exception | None = None
        if self._jwks_verifier is not None:
            try:
                authenticated = await self._jwks_verifier.verify_token(
                    raw_token,
                    issuer=self._jwks_issuer,
                    audience=self._jwks_audience,
                    revocation=self._config.revocation_store,
                )
                principal = Principal.from_jwt(authenticated)
                if not await self._verify_security_epoch_async(principal):
                    return (
                        NoCredentials() if excluded else InvalidCredentials(detail="Invalid authentication credentials")
                    )
                return Authenticated(
                    principal=principal,
                    evidence=AuthenticationEvidence(mechanism="jwt_cookie", slot="cookie"),
                )
            except (JWKSUnavailableError, ServiceUnavailableException):
                raise
            except NotAuthorizedException as exc:
                if self._jwt_auth is None:
                    return (
                        NoCredentials() if excluded else InvalidCredentials(detail="Invalid authentication credentials")
                    )
                jwks_rejection = exc
            except ValueError as exc:
                jwks_rejection = exc

        if self._jwt_auth is not None:
            try:
                if self._jwt_auth.revocation is not None or self._config.revocation_store is not None:
                    authenticated = await self._jwt_auth.verify_token_async(
                        raw_token,
                        issuer=self._hmac_issuer,
                        audience=self._hmac_audience,
                        revocation=self._config.revocation_store,
                    )
                else:
                    authenticated = self._jwt_auth.verify_token(
                        raw_token,
                        issuer=self._hmac_issuer,
                        audience=self._hmac_audience,
                    )
                principal = Principal.from_jwt(authenticated)
                if not await self._verify_security_epoch_async(principal):
                    return (
                        NoCredentials() if excluded else InvalidCredentials(detail="Invalid authentication credentials")
                    )
                return Authenticated(
                    principal=principal,
                    evidence=AuthenticationEvidence(mechanism="jwt_cookie", slot="cookie"),
                )
            except ServiceUnavailableException:
                raise
            except (ValueError, NotAuthorizedException):
                return NoCredentials() if excluded else InvalidCredentials(detail="Invalid authentication credentials")

        if jwks_rejection is not None and not excluded:
            return InvalidCredentials(detail="Invalid authentication credentials")
        return NoCredentials()

    async def _verify_security_epoch_async(self, principal: Principal[Any]) -> bool:
        """Validate ``principal`` against ``SecurityConfig.epoch_store``, failing closed on errors."""
        epoch_store = self._config.epoch_store
        if epoch_store is None:
            return True
        subject = principal.subject.strip()
        if not subject:
            return False
        raw_token_epoch = principal.claims.get("se")
        if type(raw_token_epoch) is not int or raw_token_epoch < 0:
            return False
        try:
            authoritative_epoch = await epoch_store.current_epoch(subject)
        except ServiceUnavailableException:
            raise
        except Exception as exc:
            _logger.exception("Security epoch lookup failed for subject %r", subject)
            msg = "Security epoch store is unavailable"
            raise ServiceUnavailableException(msg) from exc
        if type(authoritative_epoch) is not int or authoritative_epoch < 0:
            msg = "Security epoch store returned an invalid epoch value"
            raise ServiceUnavailableException(msg)
        return raw_token_epoch >= authoritative_epoch

    async def _enforce_security_epoch_async(
        self,
        principal: Principal[Any],
        *,
        excluded: bool,
    ) -> Principal[Any] | None:
        """Return ``principal`` when its epoch is valid, ``None`` when excluded, else raise HTTP 401."""
        if await self._verify_security_epoch_async(principal):
            return principal
        if excluded:
            return None
        raise NotAuthorizedException(
            "Invalid authentication credentials",
            headers={"WWW-Authenticate": "Bearer"},
        )

    def _authenticate_iap_by_name(
        self,
        mech_name: str,
        headers: dict[str, str],
        excluded: bool,
        raw_path: str | None,
    ) -> Authenticated[Principal[Any]] | InvalidCredentials | NoCredentials:
        entry = next((item for item in self._iap_sources if item[0] == mech_name), None)
        if entry is None:
            return NoCredentials()
        _name, header_name, source = entry
        if header_name not in headers:
            return NoCredentials()
        identity_req = self._identity_request_type(headers=headers, raw_path=raw_path)
        try:
            identity = source.resolve(identity_req)
        except NoCredentials:
            return NoCredentials()
        if identity is None:
            return NoCredentials() if excluded else InvalidCredentials(detail="Invalid IAP assertion")
        if not identity.is_authenticated:
            return NoCredentials()
        principal = _principal_from_iap_identity(identity)
        return Authenticated(
            principal=principal,
            evidence=AuthenticationEvidence(mechanism=mech_name, slot=header_name),
        )

    def _select_alternative(
        self,
        alternatives: tuple[tuple[MechanismRequirement, ...], ...],
        outcomes: Mapping[str, Authenticated[Any] | InvalidCredentials | NoCredentials],
        *,
        any_invalid: bool,
        excluded: bool,
        plan: SecurityRuntimePlan | None,
    ) -> tuple[Principal[Any] | None, tuple[AuthenticationEvidence, ...], tuple[CredentialRestrictions, ...]]:
        for alt in alternatives:
            if not alt:
                continue
            matched_results: list[Authenticated[Any]] = []
            satisfied = True
            expected_subject: str | None = None
            for req in alt:
                outcome = outcomes.get(req.name)
                if not isinstance(outcome, Authenticated):
                    satisfied = False
                    break
                principal = outcome.principal
                if not isinstance(principal, Principal) or not principal.is_authenticated:
                    satisfied = False
                    break
                if req.scopes and not frozenset(req.scopes).issubset(principal.scopes):
                    satisfied = False
                    break
                if expected_subject is None:
                    expected_subject = principal.subject
                elif principal.subject != expected_subject:
                    satisfied = False
                    break
                matched_results.append(outcome)
            if satisfied and matched_results:
                primary = matched_results[0].principal
                evidences: list[AuthenticationEvidence] = []
                restrictions: list[CredentialRestrictions] = []
                for res in matched_results:
                    if res.evidence is not None:
                        evidences.append(res.evidence)
                    restrictions.extend(res.restrictions)
                return primary, tuple(evidences), tuple(restrictions)

        if any_invalid and not excluded:
            raise NotAuthorizedException("Invalid authentication credentials", headers=self._challenge_headers())
        if plan is not None and not plan.is_optional and not excluded:
            raise NotAuthorizedException("Authentication required", headers=self._challenge_headers())
        return None, (), ()

    def _challenge_headers(self) -> dict[str, str] | None:
        if self._jwt_auth is not None or self._jwks_verifier is not None or "bearer" in self._mechanisms_by_name:
            return {"WWW-Authenticate": "Bearer"}
        return None

    def _synthetic_evidence(
        self,
        principal: Principal[Any] | None,
        headers: Mapping[str, str],
    ) -> tuple[AuthenticationEvidence, ...]:
        if principal is None or not principal.is_authenticated:
            return ()
        for iap_name, header_name, _src in self._iap_sources:
            if header_name in headers:
                return (AuthenticationEvidence(mechanism=iap_name, slot=header_name),)
        if "authorization" in headers:
            return (AuthenticationEvidence(mechanism="bearer", slot="authorization.bearer"),)
        return ()

    def _apply_identity_resolver_sync(
        self,
        principal: Principal[Any] | None,
        request: Request,
    ) -> Principal[Any] | None:
        resolver = self._config.identity_resolver
        if resolver is None or principal is None or not principal.is_authenticated:
            return principal
        resolved = resolver(principal, request) if self._identity_resolver_takes_request else resolver(principal)
        return _coerce_resolved_identity(principal, resolved)

    async def _apply_identity_resolver_async(
        self,
        principal: Principal[Any] | None,
        request: Request,
    ) -> Principal[Any] | None:
        resolver = self._config.identity_resolver
        if resolver is None or principal is None or not principal.is_authenticated:
            return principal
        resolved = resolver(principal, request) if self._identity_resolver_takes_request else resolver(principal)
        if inspect.isawaitable(resolved):
            resolved = await resolved
        return _coerce_resolved_identity(principal, resolved)

    def _apply_authorization_resolver_sync(
        self,
        principal: Principal[Any] | None,
        request: Request,
    ) -> AuthorizationSnapshot | None:
        resolver = self._config.authorization_resolver
        if resolver is None or principal is None or not principal.is_authenticated:
            return None
        resolved = resolver(principal, request) if self._authorization_resolver_takes_request else resolver(principal)
        return _coerce_authorization_snapshot(resolved)

    async def _apply_authorization_resolver_async(
        self,
        principal: Principal[Any] | None,
        request: Request,
    ) -> AuthorizationSnapshot | None:
        resolver = self._config.authorization_resolver
        if resolver is None or principal is None or not principal.is_authenticated:
            return None
        resolved = resolver(principal, request) if self._authorization_resolver_takes_request else resolver(principal)
        if inspect.isawaitable(resolved):
            resolved = await resolved
        return _coerce_authorization_snapshot(resolved)

    def _read_request_context(self, request: Request) -> tuple[dict[str, str], str, bool, str | None]:
        """Extract lowercased request headers, trusted client IP, exclusion status, and ASCII raw path."""
        if self._lowered_headers_type is not None:
            headers: dict[str, str] = self._lowered_headers_type.from_pairs(request.headers.items(), lowered=True)
        else:
            headers = request.headers_dict()
        peer = getattr(request, "client", None)
        peer_ip = peer[0] if isinstance(peer, tuple) and peer and isinstance(peer[0], str) and peer[0] else "127.0.0.1"
        if "x-forwarded-for" in headers:
            hop = _forwarded_hop(request.headers.get_all("x-forwarded-for"), self._client_hops)
            client_ip = hop or peer_ip
        else:
            client_ip = peer_ip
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
        jwks_rejection: Exception | None = None
        if verifier is not None and auth_header:
            jwks_principal: Principal[Any] | None = None
            try:
                authenticated = await verifier.verify_header(
                    auth_header,
                    issuer=self._jwks_issuer,
                    audience=self._jwks_audience,
                    revocation=self._config.revocation_store,
                )
                if authenticated is not None:
                    jwks_principal = Principal.from_jwt(authenticated)
            except (JWKSUnavailableError, ServiceUnavailableException):
                raise
            except NotAuthorizedException as exc:
                if self._jwt_auth is None:
                    if excluded:
                        return None
                    raise
                jwks_rejection = exc
            except ValueError as exc:
                jwks_rejection = exc
            if jwks_principal is not None:
                return await self._enforce_security_epoch_async(jwks_principal, excluded=excluded)

        principal: Principal[Any] | None = None
        if self._jwt_auth is not None and (
            self._jwt_auth.revocation is not None or self._config.revocation_store is not None
        ):
            try:
                authenticated = await self._jwt_auth.verify_header_async(
                    auth_header,
                    issuer=self._hmac_issuer,
                    audience=self._hmac_audience,
                    revocation=self._config.revocation_store,
                )
                if authenticated is not None:
                    principal = Principal.from_jwt(authenticated)
            except ServiceUnavailableException:
                raise
            except NotAuthorizedException:
                if excluded:
                    return None
                raise
            except ValueError as exc:
                if excluded:
                    return None
                raise NotAuthorizedException(
                    "Invalid authentication credentials",
                    headers={"WWW-Authenticate": "Bearer"},
                ) from exc
            if principal is not None:
                return await self._enforce_security_epoch_async(principal, excluded=excluded)
        else:
            principal = self._resolve_hmac_principal(auth_header, excluded)
            if principal is not None:
                return await self._enforce_security_epoch_async(principal, excluded=excluded)

        if jwks_rejection is not None and not excluded:
            if isinstance(jwks_rejection, NotAuthorizedException):
                raise jwks_rejection
            raise NotAuthorizedException(
                "Invalid authentication credentials",
                headers={"WWW-Authenticate": "Bearer"},
            ) from jwks_rejection
        return None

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
            return _principal_from_iap_identity(identity)
        return None

    def _resolve_hmac_principal(self, auth_header: str | None, excluded: bool) -> Principal | None:
        """Verify a bearer token with the HMAC guard, applying SecurityConfig issuer and audience it lacks."""
        guard = self._jwt_auth
        if guard is None:
            return None
        try:
            authenticated = guard.verify_header(auth_header, issuer=self._hmac_issuer, audience=self._hmac_audience)
        except (ValueError, NotAuthorizedException) as exc:
            if excluded:
                return None
            if isinstance(exc, NotAuthorizedException):
                raise
            raise NotAuthorizedException(
                "Invalid authentication credentials",
                headers={"WWW-Authenticate": "Bearer"},
            ) from exc
        return Principal.from_jwt(authenticated) if authenticated is not None else None

    @staticmethod
    def _builtin_bearer_placeholder(_request: Any) -> NoCredentials:
        return NoCredentials()

    @staticmethod
    def _builtin_cookie_jwt_placeholder(_request: Any) -> NoCredentials:
        return NoCredentials()

    @staticmethod
    def _builtin_iap_placeholder(_request: Any) -> NoCredentials:
        return NoCredentials()

    @staticmethod
    def _alias_security_context(ctx: TypeDependency[SecurityContext]) -> SecurityContext:
        """Expose the typed request SecurityContext under the ``security_context`` name."""
        return ctx

    @staticmethod
    def _principal_from_security_context(ctx: TypeDependency[SecurityContext]) -> Principal | None:
        """Expose the authenticated Principal carried by the request SecurityContext."""
        return ctx.principal

    @staticmethod
    def _authorization_from_security_context(ctx: TypeDependency[SecurityContext]) -> AuthorizationSnapshot:
        """Expose the effective AuthorizationSnapshot carried by the request SecurityContext."""
        return ctx.effective_authorization

    @staticmethod
    def _current_user_from_security_context(ctx: TypeDependency[SecurityContext]) -> Any:
        """Expose the typed domain user attached to the authenticated Principal, or raise 401."""
        if ctx.principal is None or not ctx.principal.is_authenticated:
            msg = "Authentication required"
            raise NotAuthorizedException(msg)
        return ctx.principal.require_user()

    @staticmethod
    def _default_security_context(
        request: Request | None = None,
        typed_principal: TypeDependency[Principal | None] = None,
        named_principal: Annotated[Principal | None, Dependency(key="principal")] = None,
    ) -> SecurityContext:
        """Return an authenticated context cached on the request, else one holding any DI-provided Principal.

        A consumed WebSocket connect token caches an authenticated context with its restrictions and
        resolved authorization; unauthenticated contexts cached by policy guards are not reused.
        """
        if request is not None:
            cached: SecurityContext | None = request.state.get(_SECURITY_CONTEXT_STATE_KEY)
            if cached is not None and cached.is_authenticated:
                return cached
        return SecurityContext(principal=typed_principal if typed_principal is not None else named_principal)


def collect_guard_security_keys(providers: Mapping[DependencyKey, Provider]) -> list[DependencyKey]:
    """Return the first non-seed security provider key consulted when evaluating security guards."""
    candidates: tuple[DependencyKey, ...] = (SecurityContext, "security_context", Principal, "principal")
    for key in candidates:
        provider = providers.get(key)
        if provider is not None and not provider.is_seed:
            return [key]
    return []


_SECURITY_CONTEXT_STATE_KEY: Final[str] = "_vertebra_security_context"
_PRESENTED_MECHANISMS_STATE_KEY: Final[str] = "_vertebra_presented_mechanisms"
_SAFE_CSRF_COOKIE_METHODS: Final[frozenset[str]] = frozenset({"GET", "HEAD", "OPTIONS"})
_TOKEN_REFRESH_ROUTE_NAME: Final[str] = "security.token_refresh"
_TOKEN_LOGOUT_ROUTE_NAME: Final[str] = "security.token_logout"
_TOKEN_ENDPOINT_ROUTE_NAMES: Final[frozenset[str]] = frozenset({_TOKEN_REFRESH_ROUTE_NAME, _TOKEN_LOGOUT_ROUTE_NAME})
_logger = logging.getLogger(__name__)


def _is_async_callable(obj: Any) -> bool:
    return obj is not None and is_coroutine_callable(obj)


def _principal_from_iap_identity(identity: Any) -> Principal[Any]:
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


def _ordered_participant_names(
    alternatives: tuple[tuple[MechanismRequirement, ...], ...],
    mechanisms: tuple[AuthenticationMechanism, ...],
) -> tuple[str, ...]:
    needed = {req.name for alt in alternatives for req in alt}
    ordered = [mech.name for mech in mechanisms if mech.name in needed]
    for name in needed:
        if name not in ordered:
            ordered.append(name)
    return tuple(ordered)


def _normalize_mechanism_result(
    raw: Any,
    mech_name: str,
) -> Authenticated[Any] | InvalidCredentials | NoCredentials | VerificationUnavailable:
    if raw is None or isinstance(raw, NoCredentials):
        return NoCredentials()
    if isinstance(raw, (InvalidCredentials, VerificationUnavailable)):
        return raw
    if isinstance(raw, Authenticated):
        evidence = raw.evidence if raw.evidence is not None else AuthenticationEvidence(mechanism=mech_name)
        return Authenticated(
            principal=raw.principal,
            evidence=evidence,
            restrictions=raw.restrictions,
        )
    if isinstance(raw, Principal):
        return Authenticated(
            principal=raw,
            evidence=AuthenticationEvidence(mechanism=mech_name),
        )
    return InvalidCredentials(detail=f"Mechanism {mech_name!r} returned an unexpected result")


def _resolver_takes_request(resolver: Callable[..., Any] | None) -> bool:
    if resolver is None:
        return False
    try:
        params = list(inspect.signature(resolver).parameters.values())
    except (TypeError, ValueError):
        return True
    positional = [
        p for p in params if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    ]
    has_varargs = any(p.kind is inspect.Parameter.VAR_POSITIONAL for p in params)
    return has_varargs or len(positional) >= 2


def _provider_takes_request(provider: Callable[..., Any] | None) -> bool:
    if provider is None:
        return False
    try:
        params = list(inspect.signature(provider).parameters.values())
    except (TypeError, ValueError):
        return False
    positional = [
        p for p in params if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    ]
    has_varargs = any(p.kind is inspect.Parameter.VAR_POSITIONAL for p in params)
    return has_varargs or len(positional) >= 1


def _coerce_resolved_identity(principal: Principal[Any], resolved: Any) -> Principal[Any]:
    if resolved is None:
        msg = "Authentication identity could not be resolved"
        raise NotAuthorizedException(msg)
    if isinstance(resolved, Principal):
        return resolved
    return msgspec.structs.replace(principal, user=resolved)


def _coerce_authorization_snapshot(resolved: Any) -> AuthorizationSnapshot | None:
    if resolved is None:
        return None
    if isinstance(resolved, AuthorizationSnapshot):
        return resolved
    msg = f"authorization_resolver must return AuthorizationSnapshot or None, got {type(resolved).__name__}"
    raise TypeError(msg)


def _cookie_path_matches(cookie_path: str, request_path: str) -> bool:
    """Return True when ``cookie_path`` path-matches ``request_path`` per RFC 6265 section 5.1.4."""
    if request_path == cookie_path:
        return True
    if not request_path.startswith(cookie_path):
        return False
    return cookie_path.endswith("/") or request_path[len(cookie_path)] == "/"


def _parse_cookie_names(cookie_lines: Sequence[str]) -> frozenset[str]:
    names: set[str] = set()
    for line in cookie_lines:
        for pair in line.split(";"):
            stripped = pair.strip()
            if not stripped:
                continue
            key, sep, _val = stripped.partition("=")
            candidate = key.strip() if sep else stripped
            if candidate:
                names.add(candidate)
    return frozenset(names)


def _fingerprint_policy(
    policy: AuthenticationPolicy,
    alternatives: tuple[tuple[MechanismRequirement, ...], ...],
) -> str:
    alt_sig = ";".join(",".join(f"{req.name}:{'+'.join(sorted(req.scopes))}" for req in alt) for alt in alternatives)
    raw = f"{type(policy).__name__}|{alt_sig}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
