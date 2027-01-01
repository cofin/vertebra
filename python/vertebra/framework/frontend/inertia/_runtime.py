"""Inertia.js v3 protocol middleware, PRG state/redirect helpers, and response primitives.

Implements the full Inertia v3 protocol: request detection, version conflict
handling, partial reloads, deferred/merge/deep-merge/once/scroll/optional
prop types, session and signed sessionless PRG flash/errors state, 303 redirect
enforcement, page object construction, circuit-broken SSR integration with CSR
fallback, and struct alias preservation.
"""

import hashlib
import inspect
import logging
import os
import threading
from collections.abc import AsyncIterable, Callable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, cast

import msgspec

from vertebra.di import Provider
from vertebra.framework.frontend.assets import AssetManifest, EarlyHintsSpec, ResolvedAssetTags
from vertebra.framework.frontend.inertia._redirects import (
    InertiaBack,
    InertiaExternalRedirect,
    InertiaRedirect,
    InertiaRedirectMiddleware,
    get_header,
)
from vertebra.framework.frontend.inertia._state import (
    MAX_SESSION_FLASH_MESSAGES,
    InertiaTransientState,
    RedirectStatePersistence,
    clear_history,
    consume_inertia_state,
    error,
    flash,
    persist_transient_state_for_redirect,
    pop_clear_flash_cookie,
    share,
)
from vertebra.framework.frontend.ssr import (
    AsyncSSRClient,
    CircuitBreakerOpenError,
    SSRCircuitBreaker,
    SSRConfig,
    SSRPlugin,
    SSRResult,
    SyncSSRClient,
    render_page_shell,
)
from vertebra.framework.plugins import InitPlugin
from vertebra.utils.concurrency import run_sync
from vertebra.utils.serializers import encode_json
from vertebra.utils.weak_cache import CopyOnWriteBoundedCache

if TYPE_CHECKING:
    from vertebra.framework.app import Vertebra
    from vertebra.framework.config import AppConfig

__all__ = (
    "MAX_SESSION_FLASH_MESSAGES",
    "AsyncInertiaMiddleware",
    "AsyncSSRClient",
    "DeepMergeProp",
    "DeferredProp",
    "InertiaBack",
    "InertiaConfig",
    "InertiaExternalRedirect",
    "InertiaHttpResponse",
    "InertiaPlugin",
    "InertiaRedirect",
    "InertiaRedirectMiddleware",
    "InertiaResponse",
    "InertiaTransientState",
    "InertiaTypeGenConfig",
    "MergeProp",
    "OnceProp",
    "OptionalProp",
    "RedirectStatePersistence",
    "SSRResult",
    "ScrollProp",
    "SyncInertiaMiddleware",
    "SyncSSRClient",
    "clear_history",
    "consume_inertia_state",
    "error",
    "flash",
    "inertia",
    "persist_transient_state_for_redirect",
    "share",
)

logger = logging.getLogger("vertebra.inertia")


class InertiaTypeGenConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Configuration controlling generated TypeScript page-prop definitions for Inertia."""

    include_default_auth: bool = True
    """Include default ``auth`` shared prop typings in generated page prop interfaces."""
    include_default_flash: bool = True
    """Include default ``flash`` typings in generated page prop interfaces."""
    output_path: str | None = None
    """Optional filesystem path where generated Inertia TypeScript definitions are written."""


class InertiaConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Configuration for the Inertia.js v3 middleware, PRG transport, and SSR integration."""

    enabled: bool = False
    """Enable Inertia.js response negotiation."""
    root_template: str = "index.html"
    """HTML template string or path rendered on initial full-page visits."""
    version: str | None = None
    """Explicit asset version string; derived from the Vite manifest hash when omitted."""
    ssr: SSRConfig | None = None
    """Optional SSR configuration attached to this Inertia application."""
    shared_data: dict[str, Any] = msgspec.field(default_factory=dict)
    """Application-wide props merged into every Inertia page response."""
    static_props: dict[str, Any] = msgspec.field(default_factory=dict)
    """Static JSON props embedded into the initial HTML shell (must not contain special prop wrappers)."""
    manifest_path: str = "dist/.vite/manifest.json"
    """Path to the Vite manifest used when computing automatic asset versions."""
    asset_manifest: AssetManifest | None = None
    """Optional pre-loaded ``AssetManifest`` used for script/CSS tags and 103 Early Hints."""
    entry: str = "index.html"
    """Manifest entrypoint key resolved when ``asset_manifest`` is configured."""
    asset_url: str = "/static/"
    """Public URL prefix prepended to manifest asset paths."""
    early_hints: bool = True
    """Emit HTTP ``Link`` headers and 103 Early Hints specs when ``asset_manifest`` is present."""
    csp_nonce_header: str = "X-CSP-Nonce"
    """Fallback header name read for CSP nonces when SecurityPlugin does not manage nonces."""
    encrypt_history: bool = False
    """Instruct Inertia v3 clients to encrypt browser history state by default."""
    extra_session_page_props: tuple[str, ...] = ()
    """Additional session keys copied automatically into Inertia page props."""
    shared_page_prop_types: dict[str, Any] = msgspec.field(default_factory=dict)
    """Optional Python type annotations describing shared page props for code generation."""
    type_gen: InertiaTypeGenConfig | None = None
    """Optional Inertia TypeScript prop generation settings."""
    sessionless: bool = False
    """Persist PRG flash/shared/error state in an HMAC-SHA256 signed cookie instead of server sessions."""
    flash_cookie_name: str = "inertia_flash"
    """HTTP cookie name used when ``sessionless`` PRG mode is enabled."""
    flash_secret: str | bytes | None = None
    """Signing secret required for HMAC-SHA256 verification when ``sessionless`` is True."""
    allow_insecure_flash_cookie: bool = False
    """Omit the ``Secure`` attribute on sessionless flash cookies for local HTTP development."""

    def __post_init__(self) -> None:
        """Validate sessionless secret requirements, tuple normalization, and static prop constraints."""
        raw_extra: Any = self.extra_session_page_props
        if isinstance(raw_extra, (str, bytes)):
            msg = "InertiaConfig.extra_session_page_props must be a sequence of session key names"
            raise ValueError(msg)
        if not isinstance(raw_extra, tuple):
            msgspec.structs.force_setattr(self, "extra_session_page_props", tuple(raw_extra))

        if self.sessionless:
            secret = self.flash_secret
            if secret is None:
                msg = "InertiaConfig.flash_secret is required when sessionless=True"
                raise ValueError(msg)
            if not secret.strip():
                msg = "InertiaConfig.flash_secret must be non-empty when sessionless=True"
                raise ValueError(msg)

        for key, value in self.static_props.items():
            if isinstance(value, _SPECIAL_PROP_TYPES):
                msg = (
                    f"InertiaConfig.static_props[{key!r}] cannot use special or merge prop wrapper "
                    f"{type(value).__name__}"
                )
                raise ValueError(msg)

    @property
    def ssr_enabled(self) -> bool:
        """Whether an SSR configuration is attached."""
        return self.ssr is not None

    def __repr__(self) -> str:
        """Return a developer representation with ``flash_secret`` redacted."""
        secret_display = "<redacted>" if self.flash_secret is not None else "None"
        return (
            f"InertiaConfig(enabled={self.enabled!r}, root_template={self.root_template!r}, "
            f"version={self.version!r}, ssr={self.ssr!r}, encrypt_history={self.encrypt_history!r}, "
            f"extra_session_page_props={self.extra_session_page_props!r}, sessionless={self.sessionless!r}, "
            f"flash_cookie_name={self.flash_cookie_name!r}, flash_secret={secret_display}, "
            f"allow_insecure_flash_cookie={self.allow_insecure_flash_cookie!r})"
        )


class DeferredProp(msgspec.Struct, frozen=True):
    """A prop whose value is deferred until a subsequent partial reload."""

    resolver: Callable[[], Any]
    """Callable producing the deferred prop value when requested."""
    group: str = "default"
    """Deferred fetch group name batched by the Inertia v3 client."""
    once: bool = False
    """Cache the resolved prop on the client across subsequent navigations when True."""
    expires_in: int | None = None
    """Optional client-side cache expiration timestamp or duration for ``once`` deferred props."""


class MergeProp(msgspec.Struct, frozen=True):
    """A prop whose value is merged during partial reloads."""

    resolver: Callable[[], Any]
    """Callable producing the incremental list or object payload to merge."""
    prepend: bool = False
    """Prepend new items instead of appending when True."""


class DeepMergeProp(msgspec.Struct, frozen=True):
    """A prop whose value is deep-merged during partial reloads."""

    resolver: Callable[[], Any]
    """Callable producing the nested mapping payload to deep-merge."""


class OnceProp(msgspec.Struct, frozen=True):
    """A prop resolved only once; subsequent requests skip it if cached."""

    resolver: Callable[[], Any]
    """Callable producing the once-cached prop value."""
    expires_in: int | None = None
    """Optional cache expiration timestamp or duration emitted in ``onceProps`` metadata."""


class ScrollProp(msgspec.Struct, frozen=True):
    """A prop carrying infinite-scroll pagination metadata."""

    resolver: Callable[[], Any]
    """Callable producing the page items for infinite scroll."""
    page_name: str = "page"
    """Query parameter name identifying the current page."""
    current_page: int = 1
    """Current 1-based page number."""
    next_page: int | None = None
    """Next page number, or None when on the last page."""
    previous_page: int | None = None
    """Previous page number, or None when on the first page."""


class OptionalProp(msgspec.Struct, frozen=True):
    """A prop resolved only during partial reloads that explicitly request it."""

    resolver: Callable[[], Any]
    """Callable producing the lazily evaluated prop value."""


class InertiaResponse(msgspec.Struct, frozen=True):
    """Value returned by an Inertia page handler."""

    component: str
    """Frontend page component name resolved by the Inertia client."""
    props: Mapping[str, Any] | msgspec.Struct = msgspec.field(default_factory=dict)
    """Page props mapping or ``msgspec.Struct`` converted via ``msgspec.to_builtins`` preserving ``rename=`` aliases."""
    encrypt_history: bool = False
    """Encrypt browser history state for this response when True."""
    clear_history: bool = False
    """Instruct the Inertia client to clear encrypted history state when True."""

    def __post_init__(self) -> None:
        """Convert top-level ``msgspec.Struct`` props preserving ``rename=`` aliases or copy mappings into a dict."""
        if isinstance(self.props, msgspec.Struct):
            converted = msgspec.to_builtins(self.props)
            if not isinstance(converted, dict):
                msg = f"InertiaResponse.props struct must serialize to a mapping, got {type(converted).__name__}"
                raise TypeError(msg)
            msgspec.structs.force_setattr(self, "props", converted)
        elif not isinstance(self.props, dict):
            msgspec.structs.force_setattr(self, "props", dict(self.props))


class InertiaHttpResponse(msgspec.Struct, frozen=True):
    """HTTP response produced by Inertia middleware."""

    status: int = 200
    """HTTP status code returned to the client."""
    headers: dict[str, str] = msgspec.field(default_factory=dict)
    """HTTP response headers emitted alongside the body."""
    body: bytes = b""
    """UTF-8 encoded HTML or JSON response body."""
    early_hints: EarlyHintsSpec | None = None
    """Optional 103 Early Hints preload specification resolved from the Vite manifest."""

    def to_fastpath_tuple(self) -> tuple[int, list[tuple[bytes, bytes]], bytes | memoryview]:
        """Serialize into the ``(status, headers, body)`` tuple native dispatch submits as a buffered response."""
        return (
            self.status,
            [(name.encode("latin-1"), value.encode("latin-1")) for name, value in self.headers.items()],
            self.body,
        )


def inertia(
    component: str,
    props: Mapping[str, Any] | msgspec.Struct | None = None,
    *,
    encrypt_history: bool = False,
    clear_history: bool = False,
) -> InertiaResponse:
    """Create an Inertia response descriptor accepting a mapping or ``msgspec.Struct``."""
    resolved_props: Mapping[str, Any] | msgspec.Struct = {} if props is None else props
    return InertiaResponse(
        component=component,
        props=resolved_props,
        encrypt_history=encrypt_history,
        clear_history=clear_history,
    )


class InertiaPlugin(InitPlugin):
    """Init plugin registering Inertia.js v3 middleware, 303 redirect middleware, DI providers, and negotiation."""

    __slots__ = (
        "_async_middleware",
        "_async_ssr_client",
        "_circuit_breaker",
        "_config",
        "_owns_ssr_clients",
        "_primary_claimed",
        "_redirect_middleware",
        "_ssr_lock",
        "_ssr_refcount",
        "_sync_middleware",
        "_sync_ssr_client",
    )

    response_type: ClassVar[type[InertiaResponse]] = InertiaResponse
    """Handler return type that route dispatch negotiates through the plugin middleware."""

    def __init__(
        self,
        config: InertiaConfig | None = None,
        *,
        ssr_client: AsyncSSRClient | SyncSSRClient | None = None,
        circuit_breaker: SSRCircuitBreaker | None = None,
    ) -> None:
        """Initialize the Inertia plugin with configuration, optional SSR client, and optional circuit breaker."""
        resolved_config = config if config is not None else InertiaConfig(enabled=True)
        if not resolved_config.enabled:
            resolved_config = msgspec.structs.replace(resolved_config, enabled=True)
        self._config = resolved_config
        self._owns_ssr_clients = False
        self._async_ssr_client: AsyncSSRClient | None = None
        self._sync_ssr_client: SyncSSRClient | None = None

        self._circuit_breaker: SSRCircuitBreaker | None = _resolve_circuit_breaker(self._config.ssr, circuit_breaker)

        if ssr_client is not None:
            if inspect.iscoroutinefunction(ssr_client.render):
                self._async_ssr_client = cast("AsyncSSRClient", ssr_client)
            else:
                self._sync_ssr_client = cast("SyncSSRClient", ssr_client)
                self._async_ssr_client = cast("AsyncSSRClient", ssr_client)
        elif self._config.ssr is not None and (
            self._config.ssr.entry or self._config.ssr.bundle_path or self._config.ssr.sidecar_command
        ):
            self._async_ssr_client = AsyncSSRClient.from_config(self._config.ssr)
            self._owns_ssr_clients = self._async_ssr_client is not None

        self._async_middleware = AsyncInertiaMiddleware(
            self._config,
            ssr_client=self._async_ssr_client,
            circuit_breaker=self._circuit_breaker,
        )
        self._sync_middleware = SyncInertiaMiddleware(
            self._config,
            ssr_client=self._sync_ssr_client,
            circuit_breaker=self._circuit_breaker,
        )
        self._redirect_middleware = InertiaRedirectMiddleware(self._config)
        self._primary_claimed = False
        self._ssr_lock = threading.Lock()
        self._ssr_refcount = 0

    @property
    def config(self) -> InertiaConfig:
        """Active Inertia.js middleware configuration."""
        return self._config

    @property
    def async_middleware(self) -> "AsyncInertiaMiddleware":
        """Asynchronous Inertia middleware bound to the application."""
        return self._async_middleware

    @property
    def sync_middleware(self) -> "SyncInertiaMiddleware":
        """Synchronous Inertia middleware bound to the application."""
        return self._sync_middleware

    @property
    def redirect_middleware(self) -> InertiaRedirectMiddleware:
        """HTTP middleware enforcing Inertia 303 redirects and PRG flash persistence."""
        return self._redirect_middleware

    @property
    def has_async_ssr(self) -> bool:
        """Whether the asynchronous middleware's SSR client renders via a coroutine."""
        client = self._async_middleware.ssr_client
        return client is not None and inspect.iscoroutinefunction(client.render)

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Register Inertia middleware, redirect middleware, DI providers, SSR adoption, and shutdown hooks."""
        existing_plugin = app_config.state.get("inertia_plugin")
        if existing_plugin is self:
            already_attached = True
            async_mw = self._async_middleware
            sync_mw = self._sync_middleware
            redirect_mw = self._redirect_middleware
        elif isinstance(existing_plugin, _InertiaAppBinding) and existing_plugin._plugin is self:
            already_attached = True
            async_mw = existing_plugin.async_middleware
            sync_mw = existing_plugin.sync_middleware
            redirect_mw = existing_plugin.redirect_middleware
        else:
            already_attached = False
            if not self._primary_claimed:
                self._primary_claimed = True
                async_mw = self._async_middleware
                sync_mw = self._sync_middleware
                redirect_mw = self._redirect_middleware
                app_config.state["inertia_plugin"] = self
            else:
                async_mw = AsyncInertiaMiddleware(
                    self._config,
                    ssr_client=self._async_ssr_client,
                    circuit_breaker=self._circuit_breaker,
                )
                sync_mw = SyncInertiaMiddleware(
                    self._config,
                    ssr_client=self._sync_ssr_client,
                    circuit_breaker=self._circuit_breaker,
                )
                redirect_mw = InertiaRedirectMiddleware(self._config)
                app_config.state["inertia_plugin"] = _InertiaAppBinding(
                    self,
                    async_mw,
                    sync_mw,
                    redirect_mw,
                )

        app_config.state["inertia_config"] = self._config
        app_config.state["inertia_middleware"] = async_mw
        app_config.state["sync_inertia_middleware"] = sync_mw

        if not any(isinstance(mw, InertiaRedirectMiddleware) for mw in app_config.middleware):
            app_config.middleware.append(redirect_mw)

        for dep_key, dep_val in (
            (InertiaConfig, self._config),
            (AsyncInertiaMiddleware, async_mw),
            (SyncInertiaMiddleware, sync_mw),
            ("inertia_middleware", async_mw),
            ("sync_inertia_middleware", sync_mw),
        ):
            app_config.dependencies.setdefault(dep_key, Provider.value(dep_val, key=dep_key, scope="app"))

        if self._adopt_ssr_client not in app_config.on_app_ready:
            app_config.on_app_ready.append(self._adopt_ssr_client)
        if self._configure_csp_nonce not in app_config.on_app_ready:
            app_config.on_app_ready.append(self._configure_csp_nonce)
        if not already_attached and self._owns_ssr_clients:
            with self._ssr_lock:
                self._ssr_refcount += 1
            app_config.on_shutdown.append(self._make_ssr_shutdown_hook())
        return app_config

    def _resolve_app_middlewares(self, app: "Vertebra") -> tuple["AsyncInertiaMiddleware", "SyncInertiaMiddleware"]:
        async_mw = app.state.get("inertia_middleware")
        sync_mw = app.state.get("sync_inertia_middleware")
        return (
            async_mw if isinstance(async_mw, AsyncInertiaMiddleware) else self._async_middleware,
            sync_mw if isinstance(sync_mw, SyncInertiaMiddleware) else self._sync_middleware,
        )

    def _configure_csp_nonce(self, app: "Vertebra") -> None:
        """Disable untrusted X-CSP-Nonce header fallback when SecurityPlugin manages CSP nonces."""
        async_mw, sync_mw = self._resolve_app_middlewares(app)
        managed = bool(app.state.get("csp_nonce_managed"))
        async_mw.bind_csp_nonce_managed(managed)
        sync_mw.bind_csp_nonce_managed(managed)

    def _adopt_ssr_client(self, app: "Vertebra") -> None:
        """Bind the application's SSRPlugin client and circuit breaker when the plugin has no client of its own.

        Runs after every plugin has initialised, so the registration order of InertiaPlugin and SSRPlugin does
        not matter. Each application keeps an isolated SSR client and circuit breaker binding.
        """
        async_mw, sync_mw = self._resolve_app_middlewares(app)
        app_breaker = app.state.get("ssr_circuit_breaker")
        if isinstance(app_breaker, SSRCircuitBreaker):
            async_mw.bind_circuit_breaker(app_breaker)
            sync_mw.bind_circuit_breaker(app_breaker)
        elif self._circuit_breaker is not None:
            async_mw.bind_circuit_breaker(self._circuit_breaker)
            sync_mw.bind_circuit_breaker(self._circuit_breaker)

        if self._async_ssr_client is not None or self._sync_ssr_client is not None:
            return
        ssr_plugin = app.state.get("ssr_plugin")
        client = ssr_plugin.client if isinstance(ssr_plugin, SSRPlugin) else None
        renders_async = client is not None and inspect.iscoroutinefunction(client.render)
        async_mw.bind_ssr_client(client)
        sync_mw.bind_ssr_client(None if renders_async else client)

    def _make_ssr_shutdown_hook(self) -> Callable[[], Any]:
        released = False

        def _claim_release() -> bool:
            nonlocal released
            if released:
                return False
            released = True
            with self._ssr_lock:
                self._ssr_refcount -= 1
                return self._ssr_refcount <= 0

        aclose = getattr(self._async_ssr_client, "aclose", None)
        if inspect.iscoroutinefunction(aclose):

            async def _release_ssr_async() -> None:
                if _claim_release() and self._async_ssr_client is not None:
                    aclose_fn = getattr(self._async_ssr_client, "aclose", None)
                    if inspect.iscoroutinefunction(aclose_fn):
                        await aclose_fn()

            return _release_ssr_async

        def _release_ssr_sync() -> None:
            if _claim_release():
                self._stop_ssr()

        return _release_ssr_sync

    def _stop_ssr(self) -> None:
        """Stop plugin-owned SSR clients during application shutdown."""
        if self._async_ssr_client is not None:
            self._async_ssr_client.stop()


class _BaseInertiaMiddleware:
    """Shared Inertia.js v3 protocol configuration, prop resolution, PRG state merging, and HTML rendering."""

    __slots__ = ("_circuit_breaker", "_config", "_csp_nonce_managed", "_ssr", "_version")

    def __init__(
        self,
        config: InertiaConfig | None = None,
        ssr_client: SyncSSRClient | AsyncSSRClient | None = None,
        circuit_breaker: SSRCircuitBreaker | None = None,
    ) -> None:
        self._config = config or InertiaConfig()
        self._csp_nonce_managed = False
        self._ssr = ssr_client
        self._circuit_breaker: SSRCircuitBreaker | None = _resolve_circuit_breaker(self._config.ssr, circuit_breaker)
        self._version: str | None = self._config.version

    @property
    def ssr_client(self) -> SyncSSRClient | AsyncSSRClient | None:
        """Bound SSR client for first-visit HTML rendering, or ``None`` for CSR."""
        return self._ssr

    @property
    def circuit_breaker(self) -> SSRCircuitBreaker | None:
        """Bound ``SSRCircuitBreaker`` guarding SSR render invocations, or ``None``."""
        return self._circuit_breaker

    def bind_ssr_client(self, ssr_client: SyncSSRClient | AsyncSSRClient | None) -> None:
        """Replace the SSR client that renders first-visit HTML; ``None`` falls back to client-side rendering."""
        self._ssr = ssr_client

    def bind_circuit_breaker(self, circuit_breaker: SSRCircuitBreaker | None) -> None:
        """Replace the ``SSRCircuitBreaker`` consulted before SSR renders."""
        self._circuit_breaker = circuit_breaker

    def bind_csp_nonce_managed(self, managed: bool) -> None:
        """Mark whether SecurityPlugin manages per-request CSP nonces for this application."""
        self._csp_nonce_managed = managed

    def get_version(self) -> str:
        """Return the current asset version string."""
        if self._version is not None:
            return self._version
        return self._compute_manifest_version()

    async def _aget_version(self) -> str:
        """Return the current asset version string, offloading manifest disk I/O off the event loop."""
        if self._version is not None:
            return self._version
        return await run_sync(self._compute_manifest_version)

    def is_inertia_request(self, request: Any) -> bool:
        """Return True when the request carries X-Inertia: true."""
        value = get_header(request, "X-Inertia") or ""
        return value.lower() == "true"

    def check_version(self, request: Any) -> str | None:
        """Compare client version against current version, returning current version on mismatch."""
        client_version = get_header(request, "X-Inertia-Version") or ""
        current = self.get_version()
        if client_version and client_version != current:
            return current
        return None

    async def _acheck_version(self, request: Any) -> str | None:
        """Compare client version against current version without blocking the event loop."""
        client_version = get_header(request, "X-Inertia-Version") or ""
        if not client_version:
            return None
        current = await self._aget_version()
        if client_version != current:
            return current
        return None

    def resolve_props(
        self,
        request: Any,
        props: dict[str, Any],
        component: str,
        *,
        shared_keys: frozenset[str] = frozenset(),
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """Resolve props synchronously and build Inertia v3 metadata."""
        to_resolve, metadata = self._plan_props(request, props, component, shared_keys=shared_keys)
        resolved: dict[str, Any] = {}
        for key, value, is_call in to_resolve:
            resolved[key] = value() if is_call else value
        return resolved, metadata

    async def aresolve_props(
        self,
        request: Any,
        props: dict[str, Any],
        component: str,
        *,
        shared_keys: frozenset[str] = frozenset(),
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """Resolve sync/async props and async iterables sequentially while preserving key order."""
        to_resolve, metadata = self._plan_props(request, props, component, shared_keys=shared_keys)
        resolved: dict[str, Any] = {}
        for idx, (key, raw_value, _) in enumerate(to_resolve):
            try:
                val = raw_value() if callable(raw_value) else raw_value
                if inspect.isawaitable(val) or (
                    isinstance(val, AsyncIterable) and not isinstance(val, (str, bytes, bytearray))
                ):
                    resolved[key] = await _finish_async_value(val)
                else:
                    resolved[key] = val
            except BaseException:
                for _, remaining, _ in to_resolve[idx + 1 :]:
                    if inspect.iscoroutine(remaining):
                        remaining.close()
                raise
        return resolved, metadata

    def build_page_object(self, request: Any, response: InertiaResponse) -> dict[str, Any]:
        """Construct the full Inertia v3 page object synchronously."""
        consumed_shared, consumed_flash, consumed_errors, consumed_clear = consume_inertia_state(
            request, config=self._config
        )
        merged_props, shared_keys = self._merge_props(request, response, consumed_shared)
        resolved_props, metadata = self.resolve_props(
            request, merged_props, response.component, shared_keys=shared_keys
        )
        return self._assemble_page_object(
            request,
            response,
            resolved_props,
            metadata,
            consumed_flash=consumed_flash,
            consumed_errors=consumed_errors,
            consumed_clear_history=consumed_clear,
        )

    async def abuild_page_object(self, request: Any, response: InertiaResponse) -> dict[str, Any]:
        """Construct the full Inertia v3 page object asynchronously."""
        consumed_shared, consumed_flash, consumed_errors, consumed_clear = consume_inertia_state(
            request, config=self._config
        )
        merged_props, shared_keys = self._merge_props(request, response, consumed_shared)
        resolved_props, metadata = await self.aresolve_props(
            request, merged_props, response.component, shared_keys=shared_keys
        )
        version = await self._aget_version()
        return self._assemble_page_object(
            request,
            response,
            resolved_props,
            metadata,
            consumed_flash=consumed_flash,
            consumed_errors=consumed_errors,
            consumed_clear_history=consumed_clear,
            version=version,
        )

    def _plan_props(
        self,
        request: Any,
        props: dict[str, Any],
        component: str,
        *,
        shared_keys: frozenset[str] = frozenset(),
    ) -> tuple[list[tuple[str, Any, bool]], dict[str, Any]]:
        """Plan prop evaluations and build Inertia v3 metadata."""
        partial_component, include_fields, exclude_fields = self._parse_partial(request)
        is_partial = partial_component is not None and partial_component == component

        reset_str = get_header(request, "X-Inertia-Reset") or ""
        reset_set = set(self._parse_csv_header(reset_str)) if reset_str else set()
        except_once_str = get_header(request, "X-Inertia-Except-Once-Props") or ""
        except_once = set(self._parse_csv_header(except_once_str)) if except_once_str else set()

        to_resolve: list[tuple[str, Any, bool]] = []
        deferred: dict[str, list[str]] = {}
        merge_props: list[str] = []
        prepend_props: list[str] = []
        deep_merge_props: list[str] = []
        scroll_props: dict[str, dict[str, Any]] = {}
        once_props: dict[str, dict[str, Any]] = {}

        for key, value in props.items():
            if is_partial and exclude_fields and key in exclude_fields:
                continue

            skip_partial = is_partial and bool(include_fields) and key not in include_fields and key not in shared_keys

            if isinstance(value, DeferredProp):
                if value.once and key in except_once and key not in reset_set:
                    continue
                if not is_partial or (include_fields and key not in include_fields):
                    deferred.setdefault(value.group, []).append(key)
                    if value.once and key not in reset_set:
                        once_props[key] = _build_once_meta(key, value.expires_in)
                    continue
                to_resolve.append((key, value.resolver, True))
                if value.once and key not in reset_set:
                    once_props[key] = _build_once_meta(key, value.expires_in)
            elif isinstance(value, MergeProp):
                if skip_partial:
                    continue
                to_resolve.append((key, value.resolver, True))
                if key not in reset_set:
                    (prepend_props if value.prepend else merge_props).append(key)
            elif isinstance(value, DeepMergeProp):
                if skip_partial:
                    continue
                to_resolve.append((key, value.resolver, True))
                if key not in reset_set:
                    deep_merge_props.append(key)
            elif isinstance(value, OnceProp):
                if (key in except_once and key not in reset_set) or skip_partial:
                    continue
                to_resolve.append((key, value.resolver, True))
                if key not in reset_set:
                    once_props[key] = _build_once_meta(key, value.expires_in)
            elif isinstance(value, ScrollProp):
                if skip_partial:
                    continue
                to_resolve.append((key, value.resolver, True))
                scroll_props[key] = {
                    "pageName": value.page_name,
                    "currentPage": value.current_page,
                    "nextPage": value.next_page,
                    "previousPage": value.previous_page,
                }
            elif isinstance(value, OptionalProp):
                if is_partial and (not include_fields or key in include_fields):
                    to_resolve.append((key, value.resolver, True))
            elif not skip_partial:
                to_resolve.append((key, value, callable(value)))

        metadata: dict[str, Any] = {}
        if deferred:
            metadata["deferredProps"] = deferred
        if merge_props:
            metadata["mergeProps"] = merge_props
        if prepend_props:
            metadata["prependProps"] = prepend_props
        if deep_merge_props:
            metadata["deepMergeProps"] = deep_merge_props
        if scroll_props:
            metadata["scrollProps"] = scroll_props
        if once_props:
            metadata["onceProps"] = once_props

        return to_resolve, metadata

    def _assemble_page_object(
        self,
        request: Any,
        response: InertiaResponse,
        resolved_props: dict[str, Any],
        metadata: dict[str, Any],
        *,
        consumed_flash: dict[str, list[str]] | None = None,
        consumed_errors: dict[str, str] | None = None,
        consumed_clear_history: bool = False,
        version: str | None = None,
    ) -> dict[str, Any]:
        """Assemble the final Inertia v3 page payload dictionary with errors, csrf_token, flash, and history flags."""
        error_bag = (get_header(request, "X-Inertia-Error-Bag") or "").strip()
        if consumed_errors:
            existing_errors = resolved_props.get("errors")
            merged_errors: dict[str, Any] = dict(existing_errors) if isinstance(existing_errors, Mapping) else {}
            if error_bag:
                bag_existing = merged_errors.get(error_bag)
                bag_map: dict[str, Any] = dict(bag_existing) if isinstance(bag_existing, Mapping) else {}
                for field_key, err_msg in consumed_errors.items():
                    bag_map.setdefault(field_key, err_msg)
                merged_errors[error_bag] = bag_map
            else:
                for field_key, err_msg in consumed_errors.items():
                    merged_errors.setdefault(field_key, err_msg)
            resolved_props["errors"] = merged_errors
        elif error_bag and isinstance(resolved_props.get("errors"), Mapping):
            existing_err_map = resolved_props["errors"]
            if existing_err_map and error_bag not in existing_err_map:
                resolved_props["errors"] = {error_bag: dict(existing_err_map)}

        req_state = getattr(request, "state", None)
        if isinstance(req_state, Mapping):
            csrf_token = req_state.get("csrf_token")
            if isinstance(csrf_token, str) and csrf_token:
                resolved_props["csrf_token"] = csrf_token

        page: dict[str, Any] = {
            "component": response.component,
            "props": resolved_props,
            "url": _build_request_url(request),
            "version": self.get_version() if version is None else version,
        }
        if consumed_flash:
            page["flash"] = consumed_flash
        if self._config.encrypt_history or response.encrypt_history:
            page["encryptHistory"] = True
        if response.clear_history or consumed_clear_history:
            page["clearHistory"] = True
        page.update(metadata)
        return page

    def _merge_props(
        self,
        request: Any,
        response: InertiaResponse,
        consumed_shared: Mapping[str, Any],
    ) -> tuple[dict[str, Any], frozenset[str]]:
        """Merge shared_data, extra_session_page_props, consumed shared state, and response props in order."""
        merged_props: dict[str, Any] = {}
        shared_key_set: set[str] = set()

        if self._config.shared_data:
            merged_props.update(self._config.shared_data)
            shared_key_set.update(self._config.shared_data.keys())

        if self._config.extra_session_page_props:
            req_state = getattr(request, "state", None)
            session = req_state.get("session") if isinstance(req_state, Mapping) else None
            if isinstance(session, Mapping):
                for session_key in self._config.extra_session_page_props:
                    if session_key in session:
                        merged_props[session_key] = session[session_key]
                        shared_key_set.add(session_key)

        if consumed_shared:
            merged_props.update(consumed_shared)
            shared_key_set.update(consumed_shared.keys())

        if isinstance(response.props, Mapping):
            merged_props.update(response.props)
        return merged_props, frozenset(shared_key_set)

    def _render_html_response(
        self,
        request: Any,
        page: dict[str, Any],
        ssr_result: SSRResult | None,
        *,
        clear_flash_cookie: str | None = None,
    ) -> InertiaHttpResponse:
        """Render the HTML page shell with resolved asset tags, early hints, CSP nonce, and flash cookie clearing."""
        state = getattr(request, "state", None)
        state_nonce = state.get("csp_nonce") if isinstance(state, Mapping) else None
        nonce_managed = self._csp_nonce_managed or (
            bool(state.get("_vertebra_csp_nonce_managed")) if isinstance(state, Mapping) else False
        )
        if isinstance(state_nonce, str) and state_nonce:
            csp_nonce: str | None = state_nonce
        elif nonce_managed:
            csp_nonce = None
        else:
            csp_nonce = get_header(request, self._config.csp_nonce_header) or None

        asset_tags: ResolvedAssetTags | None = None
        early_hints_spec: EarlyHintsSpec | None = None
        resp_headers: dict[str, str] = {
            "Content-Type": "text/html; charset=utf-8",
            "Vary": "X-Inertia",
        }
        if clear_flash_cookie is not None:
            resp_headers["Set-Cookie"] = clear_flash_cookie

        manifest = self._config.asset_manifest
        if manifest is not None and self._config.entry in manifest.entries:
            asset_tags = manifest.resolve_entry(
                self._config.entry,
                asset_url=self._config.asset_url,
                csp_nonce=csp_nonce,
            )
            if self._config.early_hints and asset_tags.early_hints.links:
                early_hints_spec = asset_tags.early_hints
                resp_headers["Link"] = early_hints_spec.to_link_header()

        html = render_page_shell(
            page,
            ssr_result,
            self._config.root_template,
            asset_tags=asset_tags,
            csp_nonce=csp_nonce,
            static_props=self._config.static_props or None,
        )
        return InertiaHttpResponse(
            status=200,
            headers=resp_headers,
            body=html.encode("utf-8"),
            early_hints=early_hints_spec,
        )

    def _compute_manifest_version(self) -> str:
        cache_key = os.path.normpath(Path(self._config.manifest_path).absolute())
        manifest_path = Path(cache_key)
        try:
            stat_res = manifest_path.stat()
        except OSError:
            return "dev"
        sig = (stat_res.st_dev, stat_res.st_ino, stat_res.st_mtime_ns, stat_res.st_size)
        cached = _MANIFEST_VERSION_CACHE.get(cache_key)
        if cached is not None and cached[:4] == sig:
            return cached[4]
        try:
            with manifest_path.open("rb") as fh:
                fd_stat = os.fstat(fh.fileno())
                fd_sig = (fd_stat.st_dev, fd_stat.st_ino, fd_stat.st_mtime_ns, fd_stat.st_size)
                fd_cached = _MANIFEST_VERSION_CACHE.get(cache_key)
                if fd_cached is not None and fd_cached[:4] == fd_sig:
                    return fd_cached[4]
                content = fh.read()
        except OSError:
            return "dev"
        version = hashlib.blake2b(content, digest_size=4).hexdigest()
        if len(content) == fd_sig[3]:
            _MANIFEST_VERSION_CACHE.set(cache_key, (*fd_sig, version))
        return version

    def _parse_partial(self, request: Any) -> tuple[str | None, list[str], list[str]]:
        """Extract (component, include_fields, exclude_fields) for partial reloads."""
        component = get_header(request, "X-Inertia-Partial-Component")
        include_str = get_header(request, "X-Inertia-Partial-Data") or ""
        exclude_str = get_header(request, "X-Inertia-Partial-Except") or ""
        return (
            component,
            self._parse_csv_header(include_str) if include_str else [],
            self._parse_csv_header(exclude_str) if exclude_str else [],
        )

    @staticmethod
    def _parse_csv_header(value: str) -> list[str]:
        """Parse comma-separated values from a header string."""
        return [field.strip() for field in value.split(",") if field.strip()]

    def _check_version_conflict(self, request: Any) -> InertiaHttpResponse | None:
        """Return a 409 version-conflict response for GET requests with a stale Inertia version."""
        req_method = getattr(request, "method", "GET")
        if req_method.upper() != "GET":
            return None
        if self.check_version(request) is not None:
            return InertiaHttpResponse(
                status=409,
                headers={"X-Inertia-Location": _build_request_url(request)},
                body=b"",
            )
        return None

    async def _acheck_version_conflict(self, request: Any) -> InertiaHttpResponse | None:
        """Return a 409 version-conflict response asynchronously without blocking the event loop."""
        req_method = getattr(request, "method", "GET")
        if req_method.upper() != "GET":
            return None
        if await self._acheck_version(request) is not None:
            return InertiaHttpResponse(
                status=409,
                headers={"X-Inertia-Location": _build_request_url(request)},
                body=b"",
            )
        return None

    @staticmethod
    def _build_json_response(
        page: dict[str, Any],
        *,
        clear_flash_cookie: str | None = None,
    ) -> InertiaHttpResponse:
        """Serialize an Inertia page object into a JSON HTTP response."""
        headers: dict[str, str] = {
            "Content-Type": "application/json",
            "X-Inertia": "true",
            "Vary": "X-Inertia",
        }
        if clear_flash_cookie is not None:
            headers["Set-Cookie"] = clear_flash_cookie
        return InertiaHttpResponse(
            status=200,
            headers=headers,
            body=encode_json(page, as_bytes=True),
        )

    @property
    def _fallback_to_csr(self) -> bool:
        return self._config.ssr.fallback_to_csr if self._config.ssr is not None else True

    def _allow_ssr_render(self) -> bool:
        """Check the circuit breaker before SSR render, raising or logging per ``fallback_to_csr``."""
        breaker = self._circuit_breaker
        if breaker is None or breaker.allow_request():
            return True
        if self._fallback_to_csr:
            logger.warning("SSR circuit breaker is open, falling back to CSR")
            return False
        raise CircuitBreakerOpenError("SSR circuit breaker is open")


class SyncInertiaMiddleware(_BaseInertiaMiddleware):
    """Synchronous Inertia.js v3 protocol handler for Vertebra native handlers."""

    __slots__ = ()

    def __init__(
        self,
        config: InertiaConfig | None = None,
        ssr_client: SyncSSRClient | None = None,
        circuit_breaker: SSRCircuitBreaker | None = None,
    ) -> None:
        super().__init__(config=config, ssr_client=ssr_client, circuit_breaker=circuit_breaker)

    def process(self, request: Any, response: InertiaResponse) -> InertiaHttpResponse:
        """Process an Inertia response into a full HTTP response synchronously."""
        is_inertia = self.is_inertia_request(request)
        if is_inertia and (conflict := self._check_version_conflict(request)) is not None:
            return conflict

        page = self.build_page_object(request, response)
        clear_cookie = pop_clear_flash_cookie(request)
        if is_inertia:
            return self._build_json_response(page, clear_flash_cookie=clear_cookie)

        ssr_result: SSRResult | None = None
        if self._config.ssr_enabled and self._ssr is not None:
            render_fn = self._ssr.render
            if inspect.iscoroutinefunction(render_fn):
                logger.warning("AsyncSSRClient passed to synchronous process(); falling back to CSR")
            elif self._allow_ssr_render():
                breaker = self._circuit_breaker
                recorded = False
                try:
                    res = render_fn(page)
                    if isinstance(res, SSRResult):
                        ssr_result = res
                    if breaker is not None:
                        breaker.record_success()
                        recorded = True
                except Exception:
                    if breaker is not None:
                        breaker.record_failure()
                        recorded = True
                    if not self._fallback_to_csr:
                        raise
                    logger.warning("SSR render failed, falling back to CSR", exc_info=True)
                finally:
                    if breaker is not None and not recorded:
                        breaker.record_failure()

        return self._render_html_response(request, page, ssr_result, clear_flash_cookie=clear_cookie)


class AsyncInertiaMiddleware(_BaseInertiaMiddleware):
    """Asynchronous Inertia.js v3 protocol handler for Vertebra native handlers."""

    __slots__ = ()

    def __init__(
        self,
        config: InertiaConfig | None = None,
        ssr_client: AsyncSSRClient | None = None,
        circuit_breaker: SSRCircuitBreaker | None = None,
    ) -> None:
        super().__init__(config=config, ssr_client=ssr_client, circuit_breaker=circuit_breaker)

    async def process(self, request: Any, response: InertiaResponse) -> InertiaHttpResponse:
        """Process an Inertia response into a full HTTP response asynchronously."""
        is_inertia = self.is_inertia_request(request)
        if is_inertia and (conflict := await self._acheck_version_conflict(request)) is not None:
            return conflict

        page = await self.abuild_page_object(request, response)
        clear_cookie = pop_clear_flash_cookie(request)
        if is_inertia:
            return self._build_json_response(page, clear_flash_cookie=clear_cookie)

        ssr_result: SSRResult | None = None
        if self._config.ssr_enabled and self._ssr is not None and self._allow_ssr_render():
            breaker = self._circuit_breaker
            recorded = False
            try:
                render_fn = self._ssr.render
                res = render_fn(page)
                ssr_result = await res if inspect.isawaitable(res) else res
                if breaker is not None:
                    breaker.record_success()
                    recorded = True
            except Exception:
                if breaker is not None:
                    breaker.record_failure()
                    recorded = True
                if not self._fallback_to_csr:
                    raise
                logger.warning("SSR render failed, falling back to CSR", exc_info=True)
            finally:
                if breaker is not None and not recorded:
                    breaker.record_failure()

        return self._render_html_response(request, page, ssr_result, clear_flash_cookie=clear_cookie)


_SPECIAL_PROP_TYPES: tuple[type[Any], ...] = (
    DeferredProp,
    MergeProp,
    DeepMergeProp,
    OnceProp,
    ScrollProp,
    OptionalProp,
)


class _InertiaAppBinding:
    """Per-application Inertia middleware binding stored in secondary ``AppConfig.state``."""

    __slots__ = (
        "_async_middleware",
        "_plugin",
        "_redirect_middleware",
        "_sync_middleware",
    )

    def __init__(
        self,
        plugin: "InertiaPlugin",
        async_middleware: "AsyncInertiaMiddleware",
        sync_middleware: "SyncInertiaMiddleware",
        redirect_middleware: InertiaRedirectMiddleware,
    ) -> None:
        self._plugin = plugin
        self._async_middleware = async_middleware
        self._sync_middleware = sync_middleware
        self._redirect_middleware = redirect_middleware

    @property
    def config(self) -> InertiaConfig:
        """Active Inertia.js middleware configuration."""
        return self._plugin.config

    @property
    def response_type(self) -> type[InertiaResponse]:
        """Handler return type negotiated through the bound Inertia middleware."""
        return self._plugin.response_type

    @property
    def async_middleware(self) -> "AsyncInertiaMiddleware":
        """Asynchronous Inertia middleware bound to this application."""
        return self._async_middleware

    @property
    def sync_middleware(self) -> "SyncInertiaMiddleware":
        """Synchronous Inertia middleware bound to this application."""
        return self._sync_middleware

    @property
    def redirect_middleware(self) -> InertiaRedirectMiddleware:
        """HTTP middleware enforcing Inertia 303 redirects for this application."""
        return self._redirect_middleware

    @property
    def has_async_ssr(self) -> bool:
        """Whether this application's asynchronous Inertia middleware renders via a coroutine."""
        client = self._async_middleware.ssr_client
        return client is not None and inspect.iscoroutinefunction(client.render)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._plugin, name)


def _build_request_url(request: Any) -> str:
    """Build the Inertia page URL including non-empty query string."""
    path = str(getattr(request, "path", "/"))
    if "?" in path:
        return path
    query_val = getattr(request, "query_string", None)
    if query_val is None:
        query_val = getattr(request, "query", None) or getattr(request, "raw_query", None)
    query_str = query_val.decode("utf-8", errors="replace") if isinstance(query_val, bytes) else str(query_val or "")
    query_str = query_str.removeprefix("?")
    return f"{path}?{query_str}" if query_str else path


def _build_once_meta(key: str, expires_in: int | None) -> dict[str, Any]:
    """Construct Inertia v3 onceProps metadata entry."""
    meta: dict[str, Any] = {"prop": key}
    if expires_in is not None:
        meta["expiresAt"] = expires_in
    return meta


_MANIFEST_VERSION_CACHE_MAX = 256
_MANIFEST_VERSION_CACHE: CopyOnWriteBoundedCache[str, tuple[int, int, int, int, str]] = CopyOnWriteBoundedCache(
    maxsize=_MANIFEST_VERSION_CACHE_MAX
)


def _resolve_circuit_breaker(
    ssr_config: SSRConfig | None,
    circuit_breaker: SSRCircuitBreaker | None,
) -> SSRCircuitBreaker | None:
    """Return an explicit circuit breaker or build one from ``ssr_config`` when enabled."""
    if circuit_breaker is not None:
        return circuit_breaker
    if ssr_config is not None and ssr_config.circuit_breaker_enabled:
        return SSRCircuitBreaker(
            failure_threshold=ssr_config.circuit_breaker_failure_threshold,
            reset_timeout=ssr_config.circuit_breaker_reset_timeout,
        )
    return None


async def _finish_async_value(value: Any) -> Any:
    """Await an awaitable and materialize any resulting async iterable."""
    if inspect.isawaitable(value):
        value = await value
    if isinstance(value, AsyncIterable) and not isinstance(value, (str, bytes, bytearray)):
        return [item async for item in value]
    return value
