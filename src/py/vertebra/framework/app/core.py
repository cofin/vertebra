"""Application configuration, lifecycle and registration API."""

import contextlib
import inspect
import logging
import re
import threading
import weakref
from collections.abc import Awaitable, Callable, Collection, Generator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal, cast

import msgspec

from vertebra._vertebra import Request
from vertebra.framework.app import discovery, offload, routing
from vertebra.framework.app import plugins as app_plugins
from vertebra.framework.config import AppConfig, CrossOriginIsolationMode, CrossOriginIsolationPolicy
from vertebra.framework.di import (
    DEFAULT_SCOPES,
    DependencyKey,
    DIContext,
    DIRegistry,
    Provider,
    coerce_dependencies,
)
from vertebra.framework.exceptions import (
    ExceptionHandler,
    NoRouteMatchFoundException,
)
from vertebra.framework.params import LayerParameters, coerce_layer_parameters
from vertebra.framework.plugins import (
    MsgspecDIPlugin,
    PluginRegistry,
)
from vertebra.framework.routing.procedures import Procedure, ProcedureRouter
from vertebra.framework.routing.response_cache import CacheExpiration, ResponseCacheConfig
from vertebra.framework.routing.router import (
    Controller,
    DependencyInput,
    ParametersInput,
    PathParamConverter,
    ResponsesInput,
    Route,
    Router,
    TypeEncodersInput,
    _bind_route_path_converters,
    _merge_layer_auth_opt,
)
from vertebra.framework.security.websocket import WebSocketSecurityConfig
from vertebra.framework.stores import (
    MemoryStore,
    acquire_shared_stores,
    release_app_shared_stores,
    release_shared_stores,
)
from vertebra.typing import LifecycleHook
from vertebra.utils.module_loader import import_module

if TYPE_CHECKING:
    from vertebra.framework.app.offload import _RouteLayers
    from vertebra.framework.middleware.config import (
        AllowedHostsConfig,
        CompressionConfig,
        CORSConfig,
        ProxyHeadersConfig,
    )
    from vertebra.framework.middleware.pipeline import MiddlewareCallable, MiddlewareInput
    from vertebra.framework.security.policy import AuthenticationPolicy
    from vertebra.server.discovery import DiscoveryDocument
    from vertebra.server.offload import JwksOffloadSpec, OffloadPlan, StaticMountOffloadSpec
    from vertebra.telemetry.logger import RequestLoggingConfig

__all__ = ("FlattenedMountRoute", "HandlerInfo", "MountAncestor", "MountOptions", "State", "Vertebra")
logger = logging.getLogger(__name__)


class State(dict[str, Any]):
    """Mutable application state dictionary seeded at app scope."""

    __slots__ = ()


class HandlerInfo(msgspec.Struct, frozen=True, gc=False, cache_hash=True):
    """Metadata stored per registered handler, serializable via msgspec."""

    handler_id: int
    method: str
    path: str
    handler_name: str
    sync_to_thread: bool = False


class MountOptions(msgspec.Struct, frozen=True):
    """Per-mount propagation and schema options for a mounted sub-application."""

    include_in_schema: bool = True
    inherit_state: bool = True
    inherit_before_send: bool = True
    inherit_websocket_middleware: bool = True
    websocket_middleware: tuple[Any, ...] = ()
    tags: tuple[str, ...] = ()


class MountAncestor(msgspec.Struct, frozen=True):
    """Mounted ``Vertebra`` ancestor along a flattened route's mount chain."""

    app: "Vertebra"
    relative_prefix: str
    inherit_state: bool = True
    inherit_before_send: bool = True


class FlattenedMountRoute(msgspec.Struct, frozen=True):
    """Mounted ``Vertebra`` route flattened into the root ingress routing table."""

    handler_id: int
    method: str
    full_path: str
    ancestors: tuple[MountAncestor, ...]
    child_handler_id: int
    child_handler: HandlerInfo
    child_callable: Callable[..., Any]


class Vertebra:
    """High-performance application container for routing, DI, procedures, plugins, and lifecycle hooks."""

    __slots__ = (
        "__weakref__",
        "_after_exception",
        "_allowed_hosts_config",
        "_before_send",
        "_compression_config",
        "_controllers",
        "_cors_config",
        "_cross_origin_isolation",
        "_databases",
        "_debug",
        "_dependencies",
        "_dependency_context",
        "_dependency_registry",
        "_dependency_scopes",
        "_di_check_graph_divergence",
        "_di_check_graph_divergence_ignore",
        "_discovery_documents",
        "_discovery_lock",
        "_discovery_revision",
        "_exception_handlers",
        "_guards",
        "_handler_index",
        "_handlers",
        "_jwks_config",
        "_middleware",
        "_mount_options",
        "_mount_paths",
        "_mounts",
        "_openapi_builder",
        "_openapi_config",
        "_opt",
        "_parameters",
        "_plugins",
        "_procedure_router",
        "_proxy_headers_config",
        "_request_logging_config",
        "_response_cache_config",
        "_route_di_registries",
        "_route_layers",
        "_router",
        "_routers",
        "_routes",
        "_routes_by_name",
        "_shutdown_hooks",
        "_startup_hooks",
        "_state",
        "_static_mounts",
        "_stores",
        "_tags",
        "_type_encoders",
        "_websocket_handlers",
        "_websocket_middleware",
        "_websocket_routes",
        "_welcome_route_active",
    )

    def __init__(
        self,
        route_handlers: Sequence[Any] = (),
        *,
        dependencies: DependencyInput = None,
        dependency_scopes: Sequence[str] = DEFAULT_SCOPES,
        di_check_graph_divergence: Literal["warn", "raise", False] = "warn",
        di_check_graph_divergence_ignore: Collection[DependencyKey] = (),
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        cors_config: "CORSConfig | None" = None,
        compression_config: "CompressionConfig | None" = None,
        proxy_headers_config: "ProxyHeadersConfig | None" = None,
        allowed_hosts_config: "AllowedHostsConfig | None" = None,
        request_logging_config: "RequestLoggingConfig | None" = None,
        jwks_config: "JwksOffloadSpec | None" = None,
        response_cache_config: ResponseCacheConfig | None = None,
        exception_handlers: Mapping[int | type[Exception], Callable[..., Any]] | None = None,
        after_exception: Sequence[Callable[..., Any]] = (),
        before_send: Sequence[Callable[..., Any]] = (),
        on_startup: Sequence[LifecycleHook] = (),
        on_shutdown: Sequence[LifecycleHook] = (),
        plugins: Sequence[Any] = (),
        state: Mapping[str, Any] | None = None,
        stores: Mapping[str, Any] | None = None,
        openapi_config: Any = None,
        type_encoders: TypeEncodersInput = None,
        opt: Mapping[str, Any] | None = None,
        auth: "AuthenticationPolicy | None" = None,
        parameters: ParametersInput = None,
        tags: Sequence[str] = (),
        on_app_init: Sequence[Callable[[AppConfig], AppConfig]] = (),
        discovery_documents: Sequence[Any] = (),
        on_app_ready: Sequence[Callable[[Any], None]] = (),
        static_mounts: "Sequence[StaticMountOffloadSpec]" = (),
        debug: bool = False,
        cross_origin_isolation: CrossOriginIsolationMode | CrossOriginIsolationPolicy = "off",
        websocket_middleware: Sequence[Any] = (),
    ) -> None:
        """Initialize a Vertebra application via the mutable AppConfig and plugin pipeline."""
        initial_parameters = list(coerce_layer_parameters(parameters))
        initial_opt = _merge_layer_auth_opt(opt, auth, layer="Vertebra")
        app_config = AppConfig(
            route_handlers=list(route_handlers),
            dependencies=coerce_dependencies(dependencies),
            dependency_scopes=tuple(dependency_scopes),
            di_check_graph_divergence=di_check_graph_divergence,
            di_check_graph_divergence_ignore=list(di_check_graph_divergence_ignore),
            guards=list(guards) if guards else [],
            middleware=list(middleware) if middleware else [],
            cors_config=cors_config,
            compression_config=compression_config,
            proxy_headers_config=proxy_headers_config,
            allowed_hosts_config=allowed_hosts_config,
            request_logging_config=request_logging_config,
            jwks_config=jwks_config,
            response_cache_config=response_cache_config,
            exception_handlers=dict(exception_handlers) if exception_handlers else {},
            after_exception=list(after_exception),
            before_send=list(before_send),
            on_startup=list(on_startup),
            on_shutdown=list(on_shutdown),
            plugins=list(plugins),
            state=dict(state) if state else {},
            stores=dict(stores) if stores else {},
            openapi_config=openapi_config,
            type_encoders=dict(type_encoders) if type_encoders else {},
            opt=initial_opt,
            parameters=initial_parameters,
            debug=bool(debug),
            cross_origin_isolation=cross_origin_isolation,
            tags=list(tags),
            on_app_init=list(on_app_init),
            discovery_documents=list(discovery_documents),
            on_app_ready=list(on_app_ready),
            static_mounts=list(static_mounts),
        )

        if not any(isinstance(plugin, MsgspecDIPlugin) for plugin in app_config.plugins):
            app_config.plugins.append(MsgspecDIPlugin())

        openapi_plugin_cls: Any = None
        if app_config.openapi_config is not None:
            openapi_mod = import_module("vertebra.framework.openapi")
            openapi_plugin_cls = openapi_mod.OpenAPIPlugin
            if not any(isinstance(plugin, openapi_plugin_cls) for plugin in app_config.plugins):
                app_config.plugins.append(openapi_plugin_cls(app_config.openapi_config))

        for hook in list(app_config.on_app_init):
            updated: Any = hook(app_config)
            if isinstance(updated, AppConfig):
                app_config = updated

        app_config = app_plugins.run_dynamic_plugin_init(app_config, seen=set())

        self._debug: bool = bool(app_config.debug)
        self._cross_origin_isolation = (
            app_config.cross_origin_isolation
            if isinstance(app_config.cross_origin_isolation, CrossOriginIsolationPolicy)
            else CrossOriginIsolationPolicy(mode=app_config.cross_origin_isolation)
        )
        self._welcome_route_active: bool = False
        self._router: Router = Router("")
        self._routers: list[Router] = []
        self._controllers: list[type[Controller] | Controller] = []
        self._routes: list[Route] = []
        self._websocket_routes: list[Route] = []
        self._websocket_handlers: dict[int, Callable[..., Any]] = {}
        self._routes_by_name: dict[str, Route] = {}
        self._databases: list[Any] = []
        self._plugins: PluginRegistry = PluginRegistry(app_config.plugins)
        self._startup_hooks: list[LifecycleHook] = list(app_config.on_startup)
        self._shutdown_hooks: list[LifecycleHook] = list(app_config.on_shutdown)
        self._state: State = State(app_config.state)
        self._stores: dict[str, Any] = dict(app_config.stores)
        self._handler_index: dict[int, HandlerInfo] = {}
        self._handlers: dict[int, Callable[..., Any]] = {}
        self._route_layers: dict[int, _RouteLayers] = {}
        self._mounts: list[tuple[str, Any, str]] = []
        self._mount_options: list[MountOptions] = []
        self._discovery_documents: dict[str, DiscoveryDocument] = {}
        self._discovery_lock = threading.Lock()
        self._discovery_revision = 0
        self._mount_paths: tuple[tuple[str, tuple[Vertebra, ...]], ...] = ()
        self._openapi_config: Any = app_config.openapi_config
        self._openapi_builder: Any = None
        self._dependencies: dict[DependencyKey, Provider] = coerce_dependencies(app_config.dependencies)
        self._di_check_graph_divergence: Literal["warn", "raise", False] = app_config.di_check_graph_divergence
        self._di_check_graph_divergence_ignore: frozenset[DependencyKey] = frozenset(
            app_config.di_check_graph_divergence_ignore
        )
        resolved_scopes = tuple(app_config.dependency_scopes) if app_config.dependency_scopes else DEFAULT_SCOPES
        self._dependency_registry: DIRegistry = app_plugins.build_app_registry(
            self._dependencies,
            scopes=resolved_scopes,
            di_plugins=self._plugins.di,
        )
        self._dependency_scopes: tuple[str, ...] = self._dependency_registry.scopes
        self._route_di_registries: list[DIRegistry] = []
        self._dependency_context: DIContext | None = None
        if "app" in self._dependency_scopes:
            active_app_seeds: dict[DependencyKey, Any] = {}
            if (
                Vertebra in self._dependency_registry.providers
                and self._dependency_registry.providers[Vertebra].is_seed
            ):
                active_app_seeds[Vertebra] = self
            if State in self._dependency_registry.providers and self._dependency_registry.providers[State].is_seed:
                active_app_seeds[State] = self._state
            self._dependency_context = DIContext(
                self._dependency_registry,
                "app",
                seeds=active_app_seeds,
                allow_lazy_seeds=True,
            ).__enter__()

        self._guards: tuple[Callable[..., Any], ...] = tuple(app_config.guards)
        self._middleware: tuple[MiddlewareCallable, ...] = tuple(app_config.middleware)
        self._cors_config: CORSConfig | None = app_config.cors_config
        self._compression_config: CompressionConfig | None = app_config.compression_config
        self._proxy_headers_config: ProxyHeadersConfig | None = app_config.proxy_headers_config
        self._allowed_hosts_config: AllowedHostsConfig | None = app_config.allowed_hosts_config
        self._request_logging_config: RequestLoggingConfig | None = app_config.request_logging_config
        self._jwks_config: JwksOffloadSpec | None = app_config.jwks_config
        self._response_cache_config: ResponseCacheConfig | None = app_config.response_cache_config
        if self._response_cache_config is not None and self._response_cache_config.store not in self._stores:
            self._stores[self._response_cache_config.store] = MemoryStore()
        self._exception_handlers: dict[int | type[Exception], Callable[..., Any]] = dict(app_config.exception_handlers)
        self._after_exception: tuple[Callable[..., Any], ...] = tuple(app_config.after_exception)
        self._before_send: tuple[Callable[..., Any], ...] = tuple(app_config.before_send)
        self._type_encoders: dict[Any, Callable[[Any], Any]] = dict(app_config.type_encoders)
        self._opt: dict[str, Any] = dict(app_config.opt)
        self._parameters: LayerParameters = coerce_layer_parameters(app_config.parameters)
        self._tags: tuple[str, ...] = tuple(app_config.tags)
        self._static_mounts: tuple[StaticMountOffloadSpec, ...] = tuple(app_config.static_mounts)
        self._websocket_middleware: tuple[Any, ...] = tuple(websocket_middleware)

        self._procedure_router = ProcedureRouter(
            guards=self._guards,
            opt=self._opt,
            di_registry=self._dependency_registry,
            app_di_context=self._dependency_context,
        )

        for doc in app_config.discovery_documents:
            self.publish_discovery_document(doc)

        for item in app_config.route_handlers:
            self.register(item)

        for callback in app_config.on_app_ready:
            callback(self)

        if app_config.openapi_config is not None:
            if openapi_plugin_cls is None:
                openapi_mod = import_module("vertebra.framework.openapi")
                openapi_plugin_cls = openapi_mod.OpenAPIPlugin
            has_openapi_plugin = any(isinstance(plugin, openapi_plugin_cls) for plugin in self._plugins)
            if not has_openapi_plugin:
                self.enable_docs(app_config.openapi_config)

        acquire_shared_stores(id(self), self._stores.values())
        finalizer = weakref.finalize(self, release_app_shared_stores, id(self))
        finalizer.atexit = False

    @property
    def cross_origin_isolation(self) -> CrossOriginIsolationPolicy:
        """Cross-origin isolation policy for the frontend serving boundary."""
        return self._cross_origin_isolation

    @property
    def routes(self) -> tuple[Route, ...]:
        """Registered HTTP route definitions in registration order."""
        return tuple(self._routes)

    @property
    def websocket_routes(self) -> tuple[Route, ...]:
        """Registered ``WEBSOCKET`` route definitions in registration order."""
        return tuple(self._websocket_routes)

    @property
    def state(self) -> State:
        """Mutable application state shared across plugins, lifespan hooks, and worker runners."""
        return self._state

    @property
    def routers(self) -> tuple[Router, ...]:
        """Registered routers in registration order."""
        return tuple(self._routers)

    @property
    def path_converters(self) -> dict[str, PathParamConverter]:
        """Shallow copy of custom path parameter converters registered on this application."""
        return self._router.path_converters

    @property
    def controllers(self) -> tuple[type[Controller] | Controller, ...]:
        """Registered Controller classes and instances in registration order."""
        return tuple(self._controllers)

    @property
    def procedures(self) -> dict[str, Procedure]:
        """Registered RPC procedures keyed by name."""
        return self._procedure_router.procedures

    @property
    def procedure_router(self) -> ProcedureRouter:
        """Primary ProcedureRouter for the application."""
        return self._procedure_router

    @property
    def dependency_registry(self) -> DIRegistry:
        """Frozen root DIRegistry for the application."""
        return self._dependency_registry

    @property
    def dependency_context(self) -> DIContext | None:
        """Root app-scoped DIContext, or None when the 'app' scope is omitted."""
        return self._dependency_context

    @property
    def di_check_graph_divergence(self) -> Literal["warn", "raise", False]:
        """Shared-scope DI graph divergence policy ('warn', 'raise', or False)."""
        return self._di_check_graph_divergence

    @property
    def di_check_graph_divergence_ignore(self) -> frozenset[DependencyKey]:
        """Dependency keys excluded from shared-scope DI graph divergence checks."""
        return self._di_check_graph_divergence_ignore

    @property
    def opt(self) -> dict[str, Any]:
        """Shallow copy of application-level custom metadata."""
        return dict(self._opt)

    @property
    def parameters(self) -> LayerParameters:
        """Application-level sequence-only layer parameter declarations."""
        return self._parameters

    @property
    def dependencies(self) -> dict[DependencyKey, Provider]:
        """Shallow copy of application-level dependency providers."""
        return dict(self._dependencies)

    @property
    def dependency_scopes(self) -> tuple[str, ...]:
        """Ordered dependency resolution scope names."""
        return self._dependency_scopes

    @property
    def guards(self) -> tuple[Callable[..., Any], ...]:
        """Application-level guard callables in execution order."""
        return self._guards

    @property
    def middleware(self) -> "tuple[MiddlewareCallable, ...]":
        """Application-level middleware callables in outer-to-inner execution order."""
        return self._middleware

    @property
    def cors_config(self) -> "CORSConfig | None":
        """Configured native CORS policy, or None when disabled."""
        return self._cors_config

    @property
    def compression_config(self) -> "CompressionConfig | None":
        """Configured native response compression policy, or None when disabled."""
        return self._compression_config

    @property
    def proxy_headers_config(self) -> "ProxyHeadersConfig | None":
        """Configured reverse-proxy header forwarding policy, or None when disabled."""
        return self._proxy_headers_config

    @property
    def allowed_hosts_config(self) -> "AllowedHostsConfig | None":
        """Configured allowed Host header validation policy, or None when disabled."""
        return self._allowed_hosts_config

    @property
    def request_logging_config(self) -> "RequestLoggingConfig | None":
        """Configured structured HTTP request/response logging policy, or None when disabled."""
        return self._request_logging_config

    @property
    def jwks_config(self) -> "JwksOffloadSpec | None":
        """Configured native Rust ingress JWKS Bearer verification policy, or None when disabled."""
        return self._jwks_config

    @property
    def response_cache_config(self) -> ResponseCacheConfig | None:
        """Configured response caching policy, or None when using route-level defaults."""
        return self._response_cache_config

    @property
    def exception_handlers(self) -> dict[int | type[Exception], Callable[..., Any]]:
        """Shallow copy of registered exception handlers keyed by status code or exception type."""
        return dict(self._exception_handlers)

    @property
    def after_exception(self) -> tuple[Callable[..., Any], ...]:
        """Registered post-exception hook callables in execution order."""
        return self._after_exception

    @property
    def before_send(self) -> tuple[Callable[..., Any], ...]:
        """Registered before-send hook callables in execution order."""
        return self._before_send

    @property
    def stores(self) -> dict[str, Any]:
        """Shallow copy of registered application stores keyed by name."""
        return dict(self._stores)

    @property
    def type_encoders(self) -> dict[Any, Callable[[Any], Any]]:
        """Shallow copy of registered custom type encoders."""
        return dict(self._type_encoders)

    @property
    def tags(self) -> tuple[str, ...]:
        """Application-level OpenAPI tags."""
        return self._tags

    @property
    def openapi_config(self) -> Any:
        """Configured OpenAPI configuration object, or None when disabled."""
        return self._openapi_config

    @property
    def handler_index(self) -> dict[int, HandlerInfo]:
        """Mapping from stable uint64 handler_id to HandlerInfo."""
        return dict(self._handler_index)

    @property
    def mounts(self) -> tuple[tuple[str, Any, str], ...]:
        """All mounted sub-applications as (prefix, app, protocol) tuples."""
        return tuple(self._mounts)

    @property
    def mount_options(self) -> tuple[MountOptions, ...]:
        """Per-mount propagation and schema options aligned with ``mounts``."""
        return tuple(self.mount_options_at(index) for index in range(len(self._mounts)))

    def mount_options_at(self, index: int) -> MountOptions:
        """Return ``MountOptions`` for the mount at ``index``, defaulting when omitted."""
        if 0 <= index < len(self._mount_options):
            return self._mount_options[index]
        return MountOptions()

    @property
    def websocket_middleware(self) -> tuple[Any, ...]:
        """Application-level WebSocket middleware wrappers in outer-to-inner execution order."""
        return self._websocket_middleware

    def ingress_route_table(
        self,
    ) -> tuple[list[tuple[str, str, int]], list[tuple[str, int]], dict[int, FlattenedMountRoute]]:
        """Build flattened ingress routes, fallback mounts, and flattened route metadata.

        Only isolated mounts with static or string prefixes contribute native routes.
        Other converters require the mount matcher to validate captured segments.
        If a parent HTTP or WebSocket route reaches a mount prefix, or a sibling mount
        overlaps it, the dispatcher handles that mount so parent routes keep their
        precedence. An isolated mount can still need a fallback for discovery, static
        files, WebSockets, custom 404s, or nested mounts.

        Returns:
            Tuple of ``(routes, mounts, flattened)`` where ``routes`` holds
            ``(method, path, handler_id)`` entries, ``mounts`` holds ``(prefix, mount_idx)``
            fallback entries, and ``flattened`` maps flattened handler IDs to
            ``FlattenedMountRoute`` records.

        Raises:
            ValueError: If a cyclic ``Vertebra`` mount graph is detected or the flattened handler
                ID space is exhausted.
        """
        return routing.build_ingress_route_table(self)

    @property
    def static_mounts(self) -> "tuple[StaticMountOffloadSpec, ...]":
        """All configured static file mounts emitted to Rust offload."""
        return self._static_mounts

    @property
    def discovery_documents(self) -> "tuple[DiscoveryDocument, ...]":
        """Published discovery documents in first-publication order, one per path."""
        return tuple(self._discovery_documents.values())

    @property
    def databases(self) -> tuple[Any, ...]:
        """Registered database configurations in registration order."""
        return tuple(self._databases)

    @property
    def plugins(self) -> PluginRegistry:
        """Immutable bucketed registry of application plugins."""
        return self._plugins

    @property
    def debug(self) -> bool:
        """Whether debug/development mode is enabled on this application."""
        return self._debug

    @debug.setter
    def debug(self, value: bool) -> None:
        """Update application debug mode and refresh bound route hook metadata."""
        new_value = bool(value)
        if self._debug != new_value:
            self._debug = new_value
            app_plugins.refresh_bound_route_metadata(self)

    def build_offload_plan(self) -> "OffloadPlan | None":
        """Build a framework-neutral Rust ``OffloadPlan`` from configured native offload policies."""
        return offload.build_offload_plan(self)

    def publish_discovery_document(self, document: "DiscoveryDocument") -> bool:
        """Store a discovery document and hand it to the ingress under every path the app is served at.

        A later document at the same normalized path replaces the earlier one. Until the worker
        activates the app at its mount paths the document stays local. A path where an enclosing
        app already holds a document keeps that document.

        Args:
            document: The document to publish.

        Returns:
            Whether the ingress holds the document at every path it was sent to. ``False`` when it
            was sent nowhere.

        Raises:
            ValueError: The document path joined with a mount path exceeds the ingress limit.
        """
        return discovery.publish_discovery_document(self, document)

    def withdraw_discovery_document(self, path: str, *, keep_worker_fallback: bool = True) -> bool:
        """Withdraw a discovery document from the ingress cache.

        Args:
            path: Absolute document path to withdraw.
            keep_worker_fallback: When ``True`` (default), keep the document in
                ``self._discovery_documents`` so worker ``DISCOVERY_HANDLER_ID`` fallback still
                serves it dynamically. When ``False``, also remove it locally.

        Returns:
            ``True`` when the document existed locally or the withdrawal reached the ingress.

        Raises:
            ValueError: If ``path`` is not a valid discovery path.
        """
        return discovery.withdraw_discovery_document(self, path, keep_worker_fallback=keep_worker_fallback)

    def extend_dependencies(self, dependencies: DependencyInput) -> DIRegistry:
        """Merge additional dependencies into the application's frozen DIRegistry after init."""
        coerced = coerce_dependencies(dependencies)
        if not coerced:
            return self._dependency_registry
        new_registry = self._dependency_registry.merge(coerced, di_plugins=self._plugins.di, name="app").freeze()
        if "app" in self._dependency_scopes:
            for route_reg in self._route_di_registries:
                app_plugins.check_app_divergence(self, new_registry, route_reg)
        if self._dependency_context is not None:
            self._dependency_context.rebind_registry(new_registry)
        self._dependency_registry = new_registry
        self._dependencies.update(coerced)
        self._procedure_router._di_registry = new_registry
        return new_registry

    def register_param_type(
        self,
        name: str | PathParamConverter,
        parser: Callable[[str], Any] | None = None,
        *,
        regex: str | re.Pattern[str] | None = None,
        formatter: Callable[[Any], str] | None = None,
        openapi_schema: Mapping[str, Any] | None = None,
        on_error: Literal["not_found", "validation_error"] = "not_found",
    ) -> PathParamConverter:
        """Register a custom path parameter converter on the application's router registry."""
        return self._router.register_param_type(
            name,
            parser,
            regex=regex,
            formatter=formatter,
            openapi_schema=openapi_schema,
            on_error=on_error,
        )

    def add_route(self, route: Route) -> None:
        """Append a single Route definition, bind its DI registry, index its handler, and notify plugins.

        Raises:
            ValueError: If a path segment references an unregistered custom parameter converter.
            RouteNameCollisionError: If the route name is already registered.
            ImproperConfigurationError: If the HTTP method and path, or the WebSocket path, is already registered.
        """
        bound_route = _bind_route_path_converters(route, converters=self._router._path_converters)
        routing.add_route(self, bound_route)

    def register(self, target: Any) -> Any:
        """Register a Router, Controller, ProcedureRouter, Procedure, Route, plugin, or decorated callable."""
        return routing.register_target(self, target)

    @contextlib.contextmanager
    def lifespan(self) -> Generator[None]:
        """Enter server_lifespan context managers for all registered CLI/server plugins."""
        with contextlib.ExitStack() as stack:
            for plugin in self._plugins:
                lifespan_fn = getattr(plugin, "server_lifespan", None)
                if callable(lifespan_fn):
                    cm = lifespan_fn(self)
                    if hasattr(cm, "__enter__"):
                        stack.enter_context(cast("contextlib.AbstractContextManager[Any]", cm))
            yield

    async def call_procedure(self, name: str, payload: Any = None, *, request: Request | None = None) -> Any:
        """Invoke a registered RPC Procedure by name using the application's DI registry and app context."""
        return await self._procedure_router.call(
            name,
            payload,
            request=request,
            di_registry=self._dependency_registry,
            app_di_context=self._dependency_context,
        )

    def route_reverse(self, name: str, **path_params: Any) -> str:
        """Build a URL path for a named route by validating and formatting path parameters."""
        target = self._routes_by_name.get(name)
        if target is None:
            msg = f"No route registered with name {name!r}"
            raise NoRouteMatchFoundException(msg)
        return target.reverse(**path_params)

    def route(
        self,
        path: str,
        *,
        http_method: str | Sequence[str],
        name: str | None = None,
        include_in_schema: bool = True,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        media_type: str | None = None,
        responses: ResponsesInput = None,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
        cache: CacheExpiration = False,
        cache_key_builder: Callable[[Any], str] | None = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a handler for one or more HTTP methods."""
        return routing.build_route(
            self,
            path,
            http_method=http_method,
            name=name,
            include_in_schema=include_in_schema,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            middleware=middleware,
            tags=tags,
            status_code=status_code,
            media_type=media_type,
            responses=responses,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
            auth=auth,
            cache=cache,
            cache_key_builder=cache_key_builder,
        )

    def get(
        self,
        path: str,
        *,
        name: str | None = None,
        include_in_schema: bool = True,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        media_type: str | None = None,
        responses: ResponsesInput = None,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
        cache: CacheExpiration = False,
        cache_key_builder: Callable[[Any], str] | None = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a GET handler."""
        return self.route(
            path,
            http_method="GET",
            name=name,
            include_in_schema=include_in_schema,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            middleware=middleware,
            tags=tags,
            status_code=status_code,
            media_type=media_type,
            responses=responses,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
            auth=auth,
            cache=cache,
            cache_key_builder=cache_key_builder,
        )

    def post(
        self,
        path: str,
        *,
        name: str | None = None,
        include_in_schema: bool = True,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        media_type: str | None = None,
        responses: ResponsesInput = None,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
        cache: CacheExpiration = False,
        cache_key_builder: Callable[[Any], str] | None = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a POST handler."""
        return self.route(
            path,
            http_method="POST",
            name=name,
            include_in_schema=include_in_schema,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            middleware=middleware,
            tags=tags,
            status_code=status_code,
            media_type=media_type,
            responses=responses,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
            auth=auth,
            cache=cache,
            cache_key_builder=cache_key_builder,
        )

    def put(
        self,
        path: str,
        *,
        name: str | None = None,
        include_in_schema: bool = True,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        media_type: str | None = None,
        responses: ResponsesInput = None,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
        cache: CacheExpiration = False,
        cache_key_builder: Callable[[Any], str] | None = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a PUT handler."""
        return self.route(
            path,
            http_method="PUT",
            name=name,
            include_in_schema=include_in_schema,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            middleware=middleware,
            tags=tags,
            status_code=status_code,
            media_type=media_type,
            responses=responses,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
            auth=auth,
            cache=cache,
            cache_key_builder=cache_key_builder,
        )

    def delete(
        self,
        path: str,
        *,
        name: str | None = None,
        include_in_schema: bool = True,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        media_type: str | None = None,
        responses: ResponsesInput = None,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
        cache: CacheExpiration = False,
        cache_key_builder: Callable[[Any], str] | None = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a DELETE handler."""
        return self.route(
            path,
            http_method="DELETE",
            name=name,
            include_in_schema=include_in_schema,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            middleware=middleware,
            tags=tags,
            status_code=status_code,
            media_type=media_type,
            responses=responses,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
            auth=auth,
            cache=cache,
            cache_key_builder=cache_key_builder,
        )

    def patch(
        self,
        path: str,
        *,
        name: str | None = None,
        include_in_schema: bool = True,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        media_type: str | None = None,
        responses: ResponsesInput = None,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
        cache: CacheExpiration = False,
        cache_key_builder: Callable[[Any], str] | None = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a PATCH handler."""
        return self.route(
            path,
            http_method="PATCH",
            name=name,
            include_in_schema=include_in_schema,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            middleware=middleware,
            tags=tags,
            status_code=status_code,
            media_type=media_type,
            responses=responses,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
            auth=auth,
            cache=cache,
            cache_key_builder=cache_key_builder,
        )

    def head(
        self,
        path: str,
        *,
        name: str | None = None,
        include_in_schema: bool = True,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        media_type: str | None = None,
        responses: ResponsesInput = None,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
        cache: CacheExpiration = False,
        cache_key_builder: Callable[[Any], str] | None = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a HEAD handler."""
        return self.route(
            path,
            http_method="HEAD",
            name=name,
            include_in_schema=include_in_schema,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            middleware=middleware,
            tags=tags,
            status_code=status_code,
            media_type=media_type,
            responses=responses,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
            auth=auth,
            cache=cache,
            cache_key_builder=cache_key_builder,
        )

    def options(
        self,
        path: str,
        *,
        name: str | None = None,
        include_in_schema: bool = True,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        media_type: str | None = None,
        responses: ResponsesInput = None,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
        cache: CacheExpiration = False,
        cache_key_builder: Callable[[Any], str] | None = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register an OPTIONS handler."""
        return self.route(
            path,
            http_method="OPTIONS",
            name=name,
            include_in_schema=include_in_schema,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            middleware=middleware,
            tags=tags,
            status_code=status_code,
            media_type=media_type,
            responses=responses,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
            auth=auth,
            cache=cache,
            cache_key_builder=cache_key_builder,
        )

    def query(
        self,
        path: str,
        *,
        name: str | None = None,
        include_in_schema: bool = True,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        media_type: str | None = None,
        responses: ResponsesInput = None,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
        cache: CacheExpiration = False,
        cache_key_builder: Callable[[Any], str] | None = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a QUERY handler."""
        return self.route(
            path,
            http_method="QUERY",
            name=name,
            include_in_schema=include_in_schema,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            middleware=middleware,
            tags=tags,
            status_code=status_code,
            media_type=media_type,
            responses=responses,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
            auth=auth,
            cache=cache,
            cache_key_builder=cache_key_builder,
        )

    def websocket(
        self,
        path: str,
        *,
        name: str | None = None,
        include_in_schema: bool = True,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        tags: Sequence[str] = (),
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
        subprotocols: Sequence[str] = (),
        allowed_origins: Sequence[str] | None = None,
        ws_security: WebSocketSecurityConfig | None = None,
        receives: Any = None,
        sends: Any = None,
    ) -> Callable[[Callable[..., Awaitable[None]]], Callable[..., Awaitable[None]]]:
        """Register an async WebSocket handler at ``path``.

        The handler must be a coroutine function with a parameter annotated as
        ``WebSocket``. Path parameters, dependencies, and guards work as on HTTP routes;
        HTTP middleware, exception handlers, and response hooks do not apply.

        Args:
            path: URL path template.
            name: Unique route name for reverse URL resolution.
            include_in_schema: Whether codegen and AsyncAPI list the route.
            dependencies: Route-scoped dependency providers.
            guards: Guards run before the handler.
            tags: Documentation tags.
            opt: Arbitrary route metadata.
            parameters: Layer parameter declarations.
            type_encoders: Custom JSON encoders used by ``WebSocket.send_json``.
            auth: Route authentication policy.
            subprotocols: Server-ordered subprotocols that ``WebSocket.accept()`` selects from.
            allowed_origins: Exact ``Origin`` values allowed instead of the same-host check.
            ws_security: Connect-token and origin security checked before the handler runs.
            receives: Type of client messages, for codegen and AsyncAPI.
            sends: Type of server messages, for codegen and AsyncAPI.

        Returns:
            Decorator that registers the handler and returns it unchanged.
        """
        return routing.build_websocket_route(
            self,
            path,
            name=name,
            include_in_schema=include_in_schema,
            dependencies=dependencies,
            guards=guards,
            tags=tags,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
            auth=auth,
            subprotocols=subprotocols,
            allowed_origins=allowed_origins,
            ws_security=ws_security,
            receives=receives,
            sends=sends,
        )

    def mount(
        self,
        prefix: str,
        sub_app: Any,
        *,
        protocol: str = "auto",
        lazy: bool = True,
        include_in_schema: bool = True,
        inherit_state: bool = True,
        inherit_before_send: bool = True,
        inherit_websocket_middleware: bool = True,
        websocket_middleware: Sequence[Any] = (),
        tags: Sequence[str] = (),
    ) -> None:
        """Mount a Vertebra, WSGI, ASGI, or RSGI sub-application under a path prefix.

        Args:
            prefix: URL path prefix where the sub-application is mounted.
            sub_app: Live sub-application object or a ``module:attr`` / ``module:factory()``
                import specification string.
            protocol: Gateway protocol (``"auto"``, ``"asgi"``, ``"wsgi"``, or ``"rsgi"``).
            lazy: When ``True`` (default) and ``sub_app`` is an import string, defer
                importing until worker startup. When ``False``, resolve immediately.
            include_in_schema: Whether mounted routes are merged into the parent OpenAPI schema.
            inherit_state: Whether parent ``request.state`` entries propagate into the mount.
            inherit_before_send: Whether parent ``before_send`` hooks run on mount responses.
            inherit_websocket_middleware: Whether parent WebSocket middleware wraps mount targets.
            websocket_middleware: Additional WebSocket middleware wrappers for this mount.
            tags: OpenAPI tags applied to routes collected from this mount.
        """
        routing.mount_subapp(
            self,
            prefix,
            sub_app,
            protocol=protocol,
            lazy=lazy,
            include_in_schema=include_in_schema,
            inherit_state=inherit_state,
            inherit_before_send=inherit_before_send,
            inherit_websocket_middleware=inherit_websocket_middleware,
            websocket_middleware=websocket_middleware,
            tags=tags,
        )

    def ensure_dev_welcome_route(self, *, force_dev: bool = False) -> bool:
        """Register the development welcome route on unclaimed ``GET /`` when debug or ``VERTEBRA_DEV`` is active."""
        return routing.ensure_dev_welcome_route(self, force_dev=force_dev)

    def enable_docs(self, config: Any = None) -> Any:
        """Enable OpenAPI schema and configured interactive documentation portals."""
        return routing.enable_docs(self, config)

    def on_startup(self, fn: LifecycleHook | None = None) -> Any:
        """Register a startup lifecycle hook directly or as a decorator."""
        if fn is None:

            def decorator(func: LifecycleHook) -> LifecycleHook:
                self._startup_hooks.append(func)
                return func

            return decorator
        self._startup_hooks.append(fn)
        return fn

    def on_shutdown(self, fn: LifecycleHook | None = None) -> Any:
        """Register a shutdown lifecycle hook directly or as a decorator."""
        if fn is None:

            def decorator(func: LifecycleHook) -> LifecycleHook:
                self._shutdown_hooks.append(func)
                return func

            return decorator
        self._shutdown_hooks.append(fn)
        return fn

    async def startup(self) -> None:
        """Reopen app-scoped DI after a previous shutdown, initialize database pools, and run startup hooks."""
        acquire_shared_stores(id(self), self._stores.values())
        if self._dependency_context is not None:
            self._dependency_context.reopen()
        for db in self._databases:
            create_pool_fn = getattr(db, "_create_pool", None) or getattr(db, "create_pool", None)
            if callable(create_pool_fn):
                res = create_pool_fn()
                if inspect.isawaitable(res):
                    await res
        await self._run_hooks(self._startup_hooks)

    async def shutdown(self) -> None:
        """Execute all registered shutdown hooks sequentially and close databases, stores, and DI resources."""
        try:
            await self._run_hooks(self._shutdown_hooks)
            for db in self._databases:
                close_pool_fn = (
                    getattr(db, "_close_pool", None) or getattr(db, "close_pool", None) or getattr(db, "close", None)
                )
                if callable(close_pool_fn):
                    res = close_pool_fn()
                    if inspect.isawaitable(res):
                        await res
            for store in release_shared_stores(id(self), self._stores.values()):
                close_store_fn = getattr(store, "aclose", None) or getattr(store, "close", None)
                if callable(close_store_fn):
                    res = close_store_fn()
                    if inspect.isawaitable(res):
                        await res
        finally:
            if self._dependency_context is not None:
                await self._dependency_context.aclose()

    @property
    def _vertebra_offload_config_json(self) -> str | None:
        """Serialized JSON offload plan consumed by ``vertebra-http`` via ``VERTEBRA_OFFLOAD_CONFIG``."""
        return offload.serialize_offload_config_json(self)

    def _activate_discovery(self, mount_path: str, *, ancestors: "tuple[Vertebra, ...]" = ()) -> None:
        """Serve this app's discovery documents under ``mount_path`` and send the stored ones there.

        A document the ingress rejects at the joined path is logged and skipped.

        Args:
            mount_path: Joined prefix the app is served at, ``""`` for the root.
            ancestors: Enclosing ``Vertebra`` apps, outermost first, whose documents take precedence.
        """
        discovery.activate_discovery(self, mount_path, ancestors=ancestors)

    @staticmethod
    async def _run_hooks(hooks: list[LifecycleHook]) -> None:
        """Execute sync or async lifecycle hooks in order."""
        for hook in hooks:
            result = hook()
            if inspect.isawaitable(result):
                await result
