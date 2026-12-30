"""Security policy compilation, request guards, and dependency providers."""

import hashlib
import inspect
import itertools
import logging
import math
import threading
import weakref
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Annotated, Any, Final, cast

import msgspec

from vertebra._vertebra import Request, Response
from vertebra.di import Dependency, Provider, TypeDependency
from vertebra.framework.cookies import find_cookie
from vertebra.framework.exceptions import NotAuthorizedException, ServiceUnavailableException, TooManyRequestsException
from vertebra.framework.plugins import InitPlugin, ReceiveRoutePlugin
from vertebra.framework.security.config import (
    IapConfig,
    JWKSConfig,
    RateLimitConfig,
    SecurityConfig,
    TokenCookieConfig,
    TokenRouteConfig,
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
from vertebra.framework.security.plugin.mechanisms import (
    _PRESENTED_MECHANISMS_STATE_KEY,
    _is_async_callable,
    _ordered_participant_names,
    _provider_takes_request,
    _resolver_takes_request,
    apply_authorization_resolver_async,
    apply_authorization_resolver_sync,
    apply_identity_resolver_async,
    apply_identity_resolver_sync,
    authenticate_bearer_async,
    authenticate_cookie_jwt_async,
    challenge_headers,
    evaluate_mechanisms_async,
    evaluate_mechanisms_sync,
    extract_client_ip,
    materialize_headers,
    read_request_context,
    resolve_principal_async,
    resolve_principal_sync,
    synthetic_evidence,
)
from vertebra.framework.security.policy import (
    AUTH_OPT_KEY,
    RUNTIME_PLAN_OPT_KEY,
    Authenticated,
    AuthenticationMechanism,
    AuthenticationPolicy,
    ExcludePolicy,
    MechanismPolicy,
    MechanismRequirement,
    OptionalPolicy,
    PublicPolicy,
    SecurityRuntimePlan,
    exclude,
    optional,
    public,
    required,
)
from vertebra.framework.security.principal import (
    AuthorizationSnapshot,
    NoCredentials,
    PermissionDeniedError,
    Principal,
    SecurityContext,
)
from vertebra.framework.security.rate_limit import RateLimitGuard, RateLimitStore, resolve_rate_limit_store
from vertebra.framework.security.revocation import AccessTokenRevocationStore, SecurityEpochStore
from vertebra.framework.security.sessions import SET_COOKIES_STATE_KEY
from vertebra.framework.security.surface import (
    _forwarded_hop,
    _matches_excluded_path,
    _normalize_exclude_patterns,
)
from vertebra.server.routing.paths import make_handler_id as _make_handler_id
from vertebra.server.routing.paths import normalize_path
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra.framework.app import Vertebra
    from vertebra.framework.config import AppConfig
    from vertebra.framework.routing.router import Route
    from vertebra.framework.security.refresh_tokens import TokenPairService
    from vertebra.framework.security.surface import _NormalizedExcludePatterns

__all__ = ("SecurityPlugin",)

_SECURITY_CONTEXT_STATE_KEY: Final[str] = "_vertebra_security_context"
_ROUTE_PLAN_STATE_KEY: Final[str] = "_vertebra_security_route_plan"
_SAFE_CSRF_COOKIE_METHODS: Final[frozenset[str]] = frozenset({"GET", "HEAD", "OPTIONS"})
_logger = logging.getLogger(__name__)


class SecurityPlugin(InitPlugin, ReceiveRoutePlugin):
    """Plugin wiring layered authentication policies, guards, CSRF, rate limiting, headers, and DI.

    The rate limiter, CSRF middleware, and header hooks are built once from the configuration,
    so an instance registered on several applications enforces and exposes the same objects on each.
    """

    __slots__ = (
        "_authorization_resolver_takes_request",
        "_base_security_cookies",
        "_base_session_cookie_prefixes",
        "_before_send_hook",
        "_client_hops",
        "_config",
        "_csp_nonce_provider",
        "_csrf_exclude_patterns",
        "_csrf_middleware",
        "_default_alternatives",
        "_default_participant_names",
        "_default_security_cookies",
        "_exclude_patterns",
        "_guards",
        "_has_async_auth",
        "_has_session_capable",
        "_hmac_audience",
        "_hmac_issuer",
        "_iap_refcount",
        "_iap_source",
        "_iap_sources",
        "_iap_sources_by_name",
        "_identity_request_type",
        "_identity_resolver_takes_request",
        "_jwks_audience",
        "_jwks_issuer",
        "_jwks_refcount",
        "_jwks_verifier",
        "_jwt_auth",
        "_lowered_headers_type",
        "_mechanisms",
        "_mechanisms_by_name",
        "_owns_iap_sources",
        "_owns_jwks_verifier",
        "_owns_rate_limit_store",
        "_rate_limit_exclude_patterns",
        "_rate_limit_refcount",
        "_rate_limit_store",
        "_rate_limiter",
        "_resolved_binding_cookie",
        "_resolved_session_cookie",
        "_resource_lock",
        "_routes_by_app",
        "_routes_by_handler_id",
        "_security_context_provider",
        "_security_context_provider_takes_request",
        "_security_cookies_by_app",
        "_session_cookies_by_app",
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
        token_pairs: "TokenPairService | None" = None,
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
        resolved_store, owns_store = resolve_rate_limit_store(rate_limit) if rate_limit is not None else (None, False)
        self._rate_limit_store: RateLimitStore | None = resolved_store
        self._owns_rate_limit_store: bool = owns_store
        self._rate_limiter: RateLimitGuard | None = (
            RateLimitGuard(
                capacity=rate_limit.effective_limit,
                refill_rate=rate_limit.effective_limit / rate_limit.window_seconds,
                max_keys=rate_limit.max_keys,
            )
            if rate_limit is not None and resolved_store is None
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
        self._iap_sources_by_name: dict[str, tuple[str, str, Any]] = {entry[0]: entry for entry in self._iap_sources}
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
        self._default_alternatives: tuple[tuple[MechanismRequirement, ...], ...] = tuple(
            (MechanismRequirement(name=m.name),) for m in self._mechanisms if m.participates_by_default
        )
        self._default_participant_names: tuple[str, ...] = tuple(
            m.name for m in self._mechanisms if m.participates_by_default
        )
        self._has_session_capable: bool = any(mech.session_capable for mech in self._mechanisms)

        self._resolved_session_cookie: str | None = self._config.session_cookie
        self._resolved_binding_cookie: str | None = self._config.binding_cookie
        self._session_cookies_by_app: dict[int, str] = {}
        self._base_security_cookies, self._base_session_cookie_prefixes = self._collect_base_security_cookies()
        self._security_cookies_by_app: weakref.WeakKeyDictionary[Vertebra, tuple[frozenset[str], tuple[str, ...]]] = (
            weakref.WeakKeyDictionary()
        )
        self._default_security_cookies: tuple[frozenset[str], tuple[str, ...]] = self._combine_security_cookies(
            self._resolved_session_cookie
        )
        self._resource_lock = threading.Lock()
        self._jwks_refcount = 0
        self._iap_refcount = 0
        self._rate_limit_refcount = 0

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
            ensure_module("vertebra.framework.security.plugin.token_routes").validate_token_pairs(
                self, token_pairs, token_routes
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

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Register security configuration, authentication providers, guards, CSRF, rate limiting, and headers."""
        if self._config.csrf_exempt_header_credentials and self._csrf_middleware is None:
            msg = "SecurityConfig.csrf_exempt_header_credentials=True requires CsrfConfig"
            raise ImproperConfigurationError(msg)

        already_attached = app_config.state.get("security_plugin") is self

        if self._resolved_session_cookie is None:
            session_cfg = app_config.state.get("session_config")
            eff_cookie = getattr(session_cfg, "effective_cookie_name", None)
            if isinstance(eff_cookie, str) and eff_cookie:
                self._resolved_session_cookie = eff_cookie
                self._default_security_cookies = self._combine_security_cookies(eff_cookie)
        if self._resolve_session_cookie_on_ready not in app_config.on_app_ready:
            app_config.on_app_ready.append(self._resolve_session_cookie_on_ready)

        app_config.state["security_plugin"] = self
        _register_app_dep(app_config, SecurityConfig, self._config, state_key=self._state_key)

        if self._config.revocation_store is not None:
            _register_app_dep(
                app_config, AccessTokenRevocationStore, self._config.revocation_store, state_key="revocation_store"
            )
        if self._config.epoch_store is not None:
            _register_app_dep(app_config, SecurityEpochStore, self._config.epoch_store, state_key="epoch_store")
        if self._config.token_cookies is not None:
            _register_app_dep(app_config, TokenCookieConfig, self._config.token_cookies, state_key="token_cookies")

        if self._config.rate_limit is not None:
            rl_cfg = self._config.rate_limit
            if self._rate_limit_store is not None:
                _register_app_dep(app_config, RateLimitStore, self._rate_limit_store, state_key="rate_limit_store")
                app_config.guards.append(
                    self._make_async_rate_limit_guard(
                        self._rate_limit_store,
                        rl_cfg,
                        self._rate_limit_exclude_patterns,
                    )
                )
                if not already_attached and self._owns_rate_limit_store:
                    with self._resource_lock:
                        self._rate_limit_refcount += 1
                    app_config.on_shutdown.append(
                        self._make_refcount_shutdown_hook(
                            "_rate_limit_refcount", self._close_rate_limit_store, is_async=True
                        )
                    )
            elif self._rate_limiter is not None:
                _register_app_dep(
                    app_config, RateLimitGuard, self._rate_limiter, state_key="rate_limiter", alias="rate_limiter"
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
            _register_app_dep(
                app_config,
                CsrfMiddleware,
                self._csrf_middleware,
                state_key="csrf_middleware",
                alias="csrf_middleware",
            )
            app_config.guards.append(self._make_csrf_guard(self._csrf_middleware, self._csrf_exclude_patterns))

        if self._jwt_auth is not None:
            _register_app_dep(app_config, JWTAuthGuard, self._jwt_auth, state_key="jwt_auth")

        if self._jwks_verifier is not None:
            _register_app_dep(app_config, JWKSVerifier, self._jwks_verifier, state_key="jwks_verifier")
            if not already_attached and self._owns_jwks_verifier:
                with self._resource_lock:
                    self._jwks_refcount += 1
                app_config.on_shutdown.append(
                    self._make_refcount_shutdown_hook("_jwks_refcount", self._close_jwks, is_async=True)
                )

        if not already_attached and self._owns_iap_sources and self._iap_sources:
            with self._resource_lock:
                self._iap_refcount += 1
            app_config.on_shutdown.append(
                self._make_refcount_shutdown_hook("_iap_refcount", self._close_iap_sources, is_async=False)
            )

        for guard in self._guards:
            app_config.guards.append(guard)

        if self._security_context_provider is not None:
            ctx_is_async = _is_async_callable(self._security_context_provider)
            ctx_fn = (
                self._make_async_custom_context_provider()
                if ctx_is_async
                else self._make_sync_custom_context_provider()
            )
            ctx_sync_to_thread: bool | None = None if ctx_is_async else False
        elif has_auth_source and self._has_async_auth:
            ctx_fn = self._make_async_context_provider()
            ctx_sync_to_thread = None
        elif has_auth_source:
            ctx_fn = self._make_sync_context_provider()
            ctx_sync_to_thread = False
        else:
            ctx_fn = SecurityPlugin._default_security_context
            ctx_sync_to_thread = False

        request_deps: list[tuple[Any, Callable[..., Any], bool | None]] = [
            (SecurityContext, ctx_fn, ctx_sync_to_thread),
            ("security_context", SecurityPlugin._alias_security_context, False),
            (AuthorizationSnapshot, SecurityPlugin._authorization_from_security_context, False),
            ("authorization_snapshot", SecurityPlugin._authorization_from_security_context, False),
            ("current_user", SecurityPlugin._current_user_from_security_context, False),
        ]
        if has_auth_source:
            request_deps.append((Principal, SecurityPlugin._principal_from_security_context, False))
        for dep_key, dep_fn, sync_to_thread in request_deps:
            app_config.dependencies.setdefault(
                dep_key,
                Provider(dep_fn, key=dep_key, scope="request", sync_to_thread=sync_to_thread),
            )

        headers_cfg = self._config.headers
        if headers_cfg is not None and headers_cfg.csp is not None and headers_cfg.csp.nonce_directives:
            existing_nonce_dep = app_config.dependencies.get("csp_nonce")
            if existing_nonce_dep is not None and existing_nonce_dep is not self._csp_nonce_provider:
                msg = "Application config already owns the reserved 'csp_nonce' dependency"
                raise ImproperConfigurationError(msg)
            if self._csp_nonce_provider is None:
                self._csp_nonce_provider = Provider(
                    _get_or_create_csp_nonce, key="csp_nonce", scope="request", sync_to_thread=False
                )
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
            ensure_module("vertebra.framework.security.plugin.token_routes").register_token_endpoints(
                app_config,
                service=self._token_pairs,
                routes=self._token_routes,
                client_key=self._client_key_for,
                verify_access=self._verify_access_principal,
                csrf=self._csrf_middleware is not None,
            )

        return app_config

    def receive_route(self, route: "Route") -> None:
        """Compile and validate the route-level ``SecurityRuntimePlan`` stored under ``RUNTIME_PLAN_OPT_KEY``."""
        if (
            self._token_endpoint_paths
            and route.method.upper() in {"POST", "ANY"}
            and normalize_path(route.path) in self._token_endpoint_paths
            and route.name
            not in ensure_module("vertebra.framework.security.plugin.token_routes").TOKEN_ENDPOINT_ROUTE_NAMES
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
            participant_names=_ordered_participant_names(alternatives, self._mechanisms) if alternatives else (),
            policy_fingerprint=_fingerprint_policy(policy, alternatives),
            is_public=isinstance(policy, PublicPolicy),
            is_excluded=isinstance(policy, ExcludePolicy),
            is_optional=isinstance(policy, OptionalPolicy),
        )
        route.opt[RUNTIME_PLAN_OPT_KEY] = plan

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
        principal = await apply_identity_resolver_async(self, token_principal, request)
        if principal is None or not principal.is_authenticated:
            msg = "WebSocket connect token identity was not confirmed"
            raise NotAuthorizedException(msg)
        authorization = await apply_authorization_resolver_async(self, principal, request)
        return msgspec.structs.replace(context, principal=principal, authorization=authorization)

    def _client_key_for(self, request: Request) -> str:
        """Return the trusted client IP used as the refresh rate-limit key."""
        return extract_client_ip(self, request)

    async def _verify_access_principal(self, request: Request) -> Principal[Any] | None:
        """Return the principal of a valid Bearer or access-cookie token, or ``None`` when none verifies."""
        bearer = await authenticate_bearer_async(self, request.headers, excluded=True)
        if isinstance(bearer, Authenticated):
            return bearer.principal
        cookie = await authenticate_cookie_jwt_async(self, request, excluded=True)
        if isinstance(cookie, Authenticated):
            return cookie.principal
        return None

    def _resolve_session_cookie_on_ready(self, app: "Vertebra") -> None:
        """Index app routes for multi-app isolation and resolve the active session cookie name."""
        app_id = id(app)
        self._routes_by_app[app_id] = {
            _make_handler_id(route.method, route.path): route for route in (*app.routes, *app.websocket_routes)
        }
        if self._config.session_cookie is not None:
            combined = self._combine_security_cookies(self._config.session_cookie)
            self._session_cookies_by_app[app_id] = self._config.session_cookie
            with self._resource_lock:
                self._security_cookies_by_app[app] = combined
            return
        session_cfg = app.state.get("session_config")
        eff_cookie = getattr(session_cfg, "effective_cookie_name", None)
        if isinstance(eff_cookie, str) and eff_cookie:
            combined = self._combine_security_cookies(eff_cookie)
            self._session_cookies_by_app[app_id] = eff_cookie
            with self._resource_lock:
                self._security_cookies_by_app[app] = combined
            if self._resolved_session_cookie is None:
                self._resolved_session_cookie = eff_cookie
                self._default_security_cookies = combined
        else:
            self._session_cookies_by_app.pop(app_id, None)
            with self._resource_lock:
                self._security_cookies_by_app[app] = (self._base_security_cookies, self._base_session_cookie_prefixes)

    def _session_cookie_for(self, app: "Vertebra | None") -> str | None:
        if self._config.session_cookie is not None:
            return self._config.session_cookie
        if app is not None:
            app_id = id(app)
            cookie = self._session_cookies_by_app.get(app_id)
            if cookie is not None:
                return cookie
            if app_id in self._routes_by_app:
                return None
            session_cfg = app.state.get("session_config")
            eff_cookie = getattr(session_cfg, "effective_cookie_name", None)
            if isinstance(eff_cookie, str) and eff_cookie:
                return eff_cookie
            return None
        return self._resolved_session_cookie

    def _make_refcount_shutdown_hook(
        self,
        attr: str,
        closer: Callable[[], Any],
        *,
        is_async: bool,
    ) -> Callable[[], Any]:
        released = False

        def _decrement() -> bool:
            nonlocal released
            if released:
                return False
            released = True
            with self._resource_lock:
                remaining = int(getattr(self, attr)) - 1
                setattr(self, attr, remaining)
                return remaining <= 0

        if is_async:

            async def _release_async() -> None:
                if _decrement():
                    await closer()

            return _release_async

        def _release_sync() -> None:
            if _decrement():
                closer()

        return _release_sync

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

    async def _close_rate_limit_store(self) -> None:
        """Close plugin-owned rate-limit stores during application shutdown."""
        if self._rate_limit_store is not None:
            close_fn = getattr(self._rate_limit_store, "aclose", None)
            if callable(close_fn):
                res = close_fn()
                if inspect.isawaitable(res):
                    await res

    def _route_and_plan_for_request(self, request: Request) -> tuple["Route | None", SecurityRuntimePlan | None]:
        app = getattr(request, "app", None)
        handler_id = request.handler_id
        cached: tuple[SecurityPlugin, Any, int, Route | None, SecurityRuntimePlan | None] | None = request.state.get(
            _ROUTE_PLAN_STATE_KEY
        )
        if cached is not None and cached[0] is self and cached[1] is app and cached[2] == handler_id:
            return cached[3], cached[4]
        route = self._route_for(app, handler_id)
        raw_plan = route.opt.get(RUNTIME_PLAN_OPT_KEY) if route is not None else None
        plan = raw_plan if isinstance(raw_plan, SecurityRuntimePlan) else None
        request.state[_ROUTE_PLAN_STATE_KEY] = (self, app, handler_id, route, plan)
        return route, plan

    def _plan_for_request(self, request: Request) -> SecurityRuntimePlan | None:
        return self._route_and_plan_for_request(request)[1]

    def _runtime_plan(self, app: "Vertebra | None", route_handler_id: int) -> SecurityRuntimePlan | None:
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

    def _route_for_request(self, request: Request) -> "Route | None":
        return self._route_and_plan_for_request(request)[0]

    def _route_for(self, app: "Vertebra | None", route_handler_id: int) -> "Route | None":
        app_routes = self._routes_by_app.get(id(app)) if app is not None else None
        route = app_routes.get(route_handler_id) if app_routes is not None else None
        return route if route is not None else self._routes_by_handler_id.get(route_handler_id)

    def _compile_alternatives(
        self,
        route: "Route",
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
        route: "Route",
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

    def _resolve_csrf_binding(self, request: Request) -> str | None:
        """Resolve the active session identifier used to bind CSRF tokens when ``bind_session=True``."""
        if self._csrf_middleware is None or not self._csrf_middleware.config.bind_session:
            return None
        state = request.state
        raw_sid = state.get("session_id")
        if isinstance(raw_sid, str) and raw_sid:
            return raw_sid
        session_obj = state.get("session")
        if (session_sid := _extract_session_id(session_obj)) is not None:
            return session_sid
        if (auth_sid := _extract_session_id(state.get("auth_session"))) is not None:
            return auth_sid
        if session_obj is not None and hasattr(session_obj, "session_id"):
            return None
        session_cookie = self._session_cookie_for(getattr(request, "app", None))
        if session_cookie is not None:
            cookie_sid = find_cookie(request.headers.get_all("cookie"), session_cookie)
            if isinstance(cookie_sid, str) and cookie_sid:
                return cookie_sid
        return None

    def _make_before_send_hook(self) -> Callable[[Response, Request], None]:
        headers_hook = (
            build_security_headers_hook(self._config.headers, self._route_for_request)
            if self._config.headers is not None
            else None
        )
        csrf_mw = self._csrf_middleware
        plan_lookup = self._plan_for_request
        resolve_binding = self._resolve_csrf_binding

        def security_before_send(response: Response, request: Request) -> None:
            if headers_hook is not None:
                headers_hook(response, request)
            if csrf_mw is not None:
                plan = plan_lookup(request)
                if plan is not None and plan.issue_csrf_cookie and request.method.upper() in _SAFE_CSRF_COOKIE_METHODS:
                    token = csrf_mw.generate_token(binding=resolve_binding(request))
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
        exclude_patterns: "_NormalizedExcludePatterns",
    ) -> Callable[..., bool]:
        """Build a compiled synchronous request guard enforcing token-bucket rate limits."""
        key_extractor = config.key_extractor
        key_header = config.key_header.lower() if config.key_header else None
        trusted_hops = config.trusted_proxy_hops
        retry_after = str(max(1, math.ceil(config.window_seconds / config.effective_limit)))
        allow = limiter.allow
        matches_excluded = _matches_excluded_path

        def enforce_rate_limit(request: Request | None = None) -> bool:
            if request is None or matches_excluded(request.path, exclude_patterns):
                return True
            client_key = _extract_rate_limit_key(request, key_extractor, key_header, trusted_hops)
            if not allow(client_key):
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
        exclude_patterns: "_NormalizedExcludePatterns",
    ) -> Callable[..., Any]:
        """Build an async request guard enforcing shared ``RateLimitStore`` budgets with fail-closed semantics."""
        key_extractor = config.key_extractor
        key_header = config.key_header.lower() if config.key_header else None
        trusted_hops = config.trusted_proxy_hops
        limit = config.effective_limit
        window_seconds = config.window_seconds
        fail_closed = config.fail_closed
        matches_excluded = _matches_excluded_path

        async def enforce_rate_limit_async(request: Request | None = None) -> bool:
            if request is None or matches_excluded(request.path, exclude_patterns):
                return True
            client_key = _extract_rate_limit_key(request, key_extractor, key_header, trusted_hops)
            try:
                decision = await store.hit(client_key, limit=limit, window_seconds=window_seconds)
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
                    raise NotAuthorizedException("Authentication required", headers=challenge_headers(self))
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
                raise NotAuthorizedException("Authentication required", headers=challenge_headers(self))
            return True

        cast("Any", enforce_auth_sync).__vertebra_internal_security_guard__ = True
        return enforce_auth_sync

    def _make_csrf_guard(
        self,
        middleware: CsrfMiddleware,
        exclude_patterns: "_NormalizedExcludePatterns",
    ) -> Callable[..., bool]:
        """Build a compiled request guard enforcing policy-driven signed double-submit CSRF tokens."""
        config = middleware.config
        safe_methods = config.safe_methods
        header_name = config.header_name.lower()
        cookie_name = config.cookie_name
        verify_tokens = middleware.verify_tokens
        matches_excluded = _matches_excluded_path
        resolve_cookie = find_cookie
        plan_lookup = self._plan_for_request
        can_exempt = self._can_exempt_header_csrf
        parse_cookie_names = _parse_cookie_names
        has_security_cookie = self._request_has_any_security_cookie
        resolve_binding = self._resolve_csrf_binding

        def enforce_csrf(request: Request | None = None) -> bool:
            if request is None or request.method.upper() in safe_methods:
                return True
            plan = plan_lookup(request)
            headers = request.headers
            cookie_lines: list[str] | None = None
            if plan is None:
                if matches_excluded(request.path, exclude_patterns):
                    return True
            else:
                if not plan.csrf_required:
                    return True
                if plan.csrf_exempt_header_credentials:
                    cookie_lines = headers.get_all("cookie")
                    if can_exempt(request, cookie_lines=cookie_lines):
                        return True
                if plan.csrf_exempt_cookieless:
                    if cookie_lines is None:
                        cookie_lines = headers.get_all("cookie")
                    if len(cookie_lines) <= 1 and not has_security_cookie(
                        parse_cookie_names(cookie_lines), getattr(request, "app", None)
                    ):
                        return True
            if cookie_lines is None:
                cookie_lines = headers.get_all("cookie")
            cookie_token = resolve_cookie(cookie_lines, cookie_name)
            if not verify_tokens(headers.get(header_name), cookie_token, binding=resolve_binding(request)):
                raise PermissionDeniedError("CSRF token missing or invalid")
            return True

        cast("Any", enforce_csrf).__vertebra_internal_security_guard__ = True
        return enforce_csrf

    def _can_exempt_header_csrf(self, request: Request, *, cookie_lines: list[str] | None = None) -> bool:
        """Enforce all 5 runtime invariants for ``csrf_exempt_header_credentials``."""
        ctx = request.state.get(_SECURITY_CONTEXT_STATE_KEY)
        if not isinstance(ctx, SecurityContext) or not ctx.is_authenticated or not ctx.evidence:
            return False

        if bool(request.state.get("session")):
            return False

        resolved_cookie_lines = request.headers.get_all("cookie") if cookie_lines is None else cookie_lines
        if len(resolved_cookie_lines) > 1:
            return False

        present_cookies = _parse_cookie_names(resolved_cookie_lines)
        if self._request_has_any_security_cookie(present_cookies, getattr(request, "app", None)):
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

    def _collect_base_security_cookies(self) -> tuple[frozenset[str], tuple[str, ...]]:
        names: set[str] = set()
        prefixes: set[str] = set()
        if self._csrf_middleware is not None:
            names.add(self._csrf_middleware.config.cookie_name)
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
                        if mech.session_capable and attr in ("session_cookie_name", "session_cookie"):
                            prefixes.add(f"{cookie_val}-")
                for sub_attr, name_attr in (("binding", "cookie_name"), ("config", "cookie_name")):
                    sub_obj = getattr(candidate, sub_attr, None)
                    sub_name = getattr(sub_obj, name_attr, None)
                    if isinstance(sub_name, str) and sub_name:
                        names.add(sub_name)
        return frozenset(names), tuple(sorted(prefixes))

    def _combine_security_cookies(self, session_cookie: str | None) -> tuple[frozenset[str], tuple[str, ...]]:
        if session_cookie is None:
            return self._base_security_cookies, self._base_session_cookie_prefixes
        names = self._base_security_cookies | {session_cookie}
        prefix = f"{session_cookie}-"
        prefixes = (
            self._base_session_cookie_prefixes
            if prefix in self._base_session_cookie_prefixes
            else (*self._base_session_cookie_prefixes, prefix)
        )
        return names, prefixes

    def _security_cookies_for(self, app: "Vertebra | None" = None) -> tuple[frozenset[str], tuple[str, ...]]:
        if app is not None:
            with self._resource_lock:
                cached = self._security_cookies_by_app.get(app)
            if cached is not None:
                return cached
            return self._combine_security_cookies(self._session_cookie_for(app))
        return self._default_security_cookies

    def _request_has_any_security_cookie(
        self,
        present_cookies: frozenset[str],
        app: "Vertebra | None" = None,
    ) -> bool:
        if not present_cookies:
            return False
        security_cookies, session_prefixes = self._security_cookies_for(app)
        if not security_cookies.isdisjoint(present_cookies):
            return True
        return bool(session_prefixes) and any(name.startswith(session_prefixes) for name in present_cookies)

    def _security_cookie_names(self, app: "Vertebra | None" = None) -> frozenset[str]:
        return self._security_cookies_for(app)[0]

    def _make_sync_custom_context_provider(self) -> Callable[..., SecurityContext]:
        """Build a synchronous request SecurityContext provider backed by ``security_context_provider``."""

        def resolve_custom_security_context(request: Request | None = None) -> SecurityContext:
            return (
                self._invoke_custom_context_provider_sync(None)
                if request is None
                else self._resolve_custom_context_sync(request)
            )

        return resolve_custom_security_context

    def _make_async_custom_context_provider(self) -> Callable[..., Any]:
        """Build an asynchronous request SecurityContext provider backed by ``security_context_provider``."""

        async def resolve_custom_security_context_async(request: Request | None = None) -> SecurityContext:
            return (
                await self._invoke_custom_context_provider_async(None)
                if request is None
                else await self._resolve_custom_context_async(request)
            )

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
        return self._cache_context(request, self._invoke_custom_context_provider_sync(request))

    async def _resolve_custom_context_async(self, request: Request) -> SecurityContext:
        cached = request.state.get(_SECURITY_CONTEXT_STATE_KEY)
        if isinstance(cached, SecurityContext):
            return cached
        return self._cache_context(request, await self._invoke_custom_context_provider_async(request))

    def _make_sync_context_provider(self) -> Callable[..., SecurityContext]:
        """Build a synchronous request SecurityContext provider backed by JWTAuthGuard, IAP, or sync mechanisms."""

        def resolve_security_context(request: Request | None = None) -> SecurityContext:
            return SecurityContext() if request is None else self._resolve_context_sync(request)

        return resolve_security_context

    def _make_async_context_provider(self) -> Callable[..., Any]:
        """Build an asynchronous request SecurityContext provider backed by JWKS, JWT, IAP, or async mechanisms."""

        async def resolve_security_context_async(request: Request | None = None) -> SecurityContext:
            return SecurityContext() if request is None else await self._resolve_context_async(request)

        return resolve_security_context_async

    def _resolve_context_sync(self, request: Request) -> SecurityContext:
        cached = request.state.get(_SECURITY_CONTEXT_STATE_KEY)
        if isinstance(cached, SecurityContext):
            return cached
        plan = self._plan_for_request(request)
        if plan is not None and (plan.is_excluded or plan.is_public):
            return self._cache_context(
                request,
                SecurityContext(
                    principal=None,
                    client_ip=extract_client_ip(self, request),
                    headers=materialize_headers(self, request),
                ),
            )
        headers_view, client_ip, excluded, raw_path = read_request_context(self, request)
        materialized_headers: dict[str, str] | None = None
        if self._iap_sources and any(header_name in headers_view for _name, header_name, _src in self._iap_sources):
            materialized_headers = materialize_headers(self, request)
            headers_view = materialized_headers
        if self._uses_mechanism_pipeline(plan):
            principal, evidence, restrictions = evaluate_mechanisms_sync(
                self,
                request,
                headers=headers_view,
                excluded=excluded,
                raw_path=raw_path,
                plan=plan,
            )
        else:
            principal = resolve_principal_sync(self, headers_view, excluded, raw_path)
            evidence = synthetic_evidence(self, principal, headers_view)
            restrictions = ()
        principal = apply_identity_resolver_sync(self, principal, request)
        authorization = apply_authorization_resolver_sync(self, principal, request)
        return self._cache_context(
            request,
            SecurityContext(
                principal=principal,
                client_ip=client_ip,
                headers=materialized_headers
                if materialized_headers is not None
                else materialize_headers(self, request),
                authorization=authorization,
                evidence=evidence,
                restrictions=restrictions,
            ),
        )

    async def _resolve_context_async(self, request: Request) -> SecurityContext:
        cached = request.state.get(_SECURITY_CONTEXT_STATE_KEY)
        if isinstance(cached, SecurityContext):
            return cached
        plan = self._plan_for_request(request)
        if plan is not None and (plan.is_excluded or plan.is_public):
            return self._cache_context(
                request,
                SecurityContext(
                    principal=None,
                    client_ip=extract_client_ip(self, request),
                    headers=materialize_headers(self, request),
                ),
            )
        headers_view, client_ip, excluded, raw_path = read_request_context(self, request)
        materialized_headers: dict[str, str] | None = None
        if self._iap_sources and any(header_name in headers_view for _name, header_name, _src in self._iap_sources):
            materialized_headers = materialize_headers(self, request)
            headers_view = materialized_headers
        if self._uses_mechanism_pipeline(plan):
            principal, evidence, restrictions = await evaluate_mechanisms_async(
                self,
                request,
                headers=headers_view,
                excluded=excluded,
                raw_path=raw_path,
                plan=plan,
            )
        else:
            principal = await resolve_principal_async(self, headers_view, excluded, raw_path)
            evidence = synthetic_evidence(self, principal, headers_view)
            restrictions = ()
        principal = await apply_identity_resolver_async(self, principal, request)
        authorization = await apply_authorization_resolver_async(self, principal, request)
        return self._cache_context(
            request,
            SecurityContext(
                principal=principal,
                client_ip=client_ip,
                headers=materialized_headers
                if materialized_headers is not None
                else materialize_headers(self, request),
                authorization=authorization,
                evidence=evidence,
                restrictions=restrictions,
            ),
        )

    def _uses_mechanism_pipeline(self, plan: SecurityRuntimePlan | None) -> bool:
        return bool(
            self._config.mechanisms
            or self._config.token_cookies is not None
            or (plan is not None and plan.alternatives)
        )

    @staticmethod
    def _cache_context(request: Request, ctx: SecurityContext) -> SecurityContext:
        request.state[_SECURITY_CONTEXT_STATE_KEY] = ctx
        return ctx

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


def _register_app_dep(
    app_config: "AppConfig",
    key: Any,
    value: Any,
    *,
    state_key: str,
    alias: str | None = None,
) -> None:
    app_config.state[state_key] = value
    app_config.dependencies.setdefault(key, Provider.value(value, key=key, scope="app"))
    if alias is not None:
        app_config.dependencies.setdefault(alias, Provider.value(value, key=alias, scope="app"))


def _extract_session_id(obj: Any) -> str | None:
    if obj is None:
        return None
    sid = (
        obj.get("session_id")
        if isinstance(obj, Mapping) and not hasattr(obj, "session_id")
        else getattr(obj, "session_id", None)
    )
    return sid if isinstance(sid, str) and sid else None


def _extract_rate_limit_key(
    request: Request,
    key_extractor: Callable[[Request], str | None] | None,
    key_header: str | None,
    trusted_hops: int,
) -> str:
    client_key: str | None = None
    if key_extractor is not None:
        client_key = key_extractor(request)
    elif key_header is not None:
        client_key = _forwarded_hop(request.headers.get_all(key_header), trusted_hops)
        if client_key is None and request.client is not None and request.client[0]:
            client_key = request.client[0]
    elif request.client is not None and request.client[0]:
        client_key = request.client[0]
    return client_key or ""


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
