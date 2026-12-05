"""Application container for Vertebra.

Provides routing, Controller and ProcedureRouter registration, hierarchical DI,
sub-application mounting, handler ID indexing, and startup/shutdown lifecycle hooks.
"""

from __future__ import annotations

import contextlib
import functools
import inspect
import os
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from typing import Any, Literal, cast

import msgspec

from vertebra._vertebra import Request, Response, discovery_publish
from vertebra.framework._config import AppConfig, CrossOriginIsolationMode, CrossOriginIsolationPolicy
from vertebra.framework._exceptions import ExceptionHandler
from vertebra.framework._plugins import (
    CLIPluginProtocol,
    DIPlugin,
    InitPluginProtocol,
    MsgspecDIPlugin,
    OpenAPISchemaPlugin,
    PluginRegistry,
    ReceiveRoutePlugin,
    SerializationPlugin,
)
from vertebra.framework._router import (
    Controller,
    DependencyInput,
    ParametersInput,
    Route,
    Router,
    TypeEncodersInput,
    _compile_path_template,
    _make_handler_id,
    _normalize_path,
    _normalize_prefix,
)
from vertebra.framework._welcome import WelcomePageRenderer
from vertebra.framework.di import (
    DEFAULT_SCOPES,
    DependencyKey,
    DIContext,
    DIRegistry,
    Provider,
    check_divergence,
    coerce_dependencies,
)
from vertebra.framework.params import LayerParameters, coerce_layer_parameters
from vertebra.framework.procedures import Procedure, ProcedureRouter
from vertebra.framework.security import Principal, SecurityContext
from vertebra.server._discovery import DiscoveryDocument
from vertebra.server._mounts import resolve_mount_target, validate_mount_target_spec
from vertebra.typing import LifecycleHook
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_grpc_frame_into

__all__ = ("CrossOriginIsolationPolicy", "HandlerInfo", "LifecycleHook", "State", "Vertebra", "_make_handler_id")


class State(dict[str, Any]):
    """Mutable application state dictionary seeded at app scope."""


def _build_app_registry(
    dependencies: Mapping[DependencyKey, Provider],
    *,
    scopes: Sequence[str],
    di_plugins: Sequence[Any],
) -> DIRegistry:
    """Build and freeze the root application DIRegistry with framework seeds and user overrides."""
    registry = DIRegistry(scopes=scopes, di_plugins=di_plugins, name="app")
    if "app" in registry.scopes:
        registry.register_seed(Vertebra, scope="app")
        registry.register_seed(State, scope="app")
    if "request" in registry.scopes:
        registry.register_seed(Request, scope="request")
        registry.register_seed(SecurityContext, scope="request")
        registry.register_seed(Principal, scope="request")
    if dependencies:
        registry.register_many(dependencies)
    return registry.freeze()


def _is_plugin(target: Any) -> bool:
    """Return True when ``target`` implements a Vertebra plugin protocol or lifespan hook."""
    return isinstance(
        target,
        (
            InitPluginProtocol,
            CLIPluginProtocol,
            ReceiveRoutePlugin,
            SerializationPlugin,
            DIPlugin,
            OpenAPISchemaPlugin,
        ),
    ) or callable(getattr(target, "server_lifespan", None))


def _run_dynamic_plugin_init(app_config: AppConfig, *, seen: set[int]) -> AppConfig:
    """Run ``on_app_init`` on every uninitialized ``InitPluginProtocol`` including appended children."""
    while True:
        initialized_any = False
        for plugin in list(app_config.plugins):
            plugin_id = id(plugin)
            if plugin_id in seen:
                continue
            seen.add(plugin_id)
            if isinstance(plugin, InitPluginProtocol):
                updated = plugin.on_app_init(app_config)
                if isinstance(updated, AppConfig):
                    app_config = updated
                initialized_any = True
        if not initialized_any:
            break
    return app_config


class HandlerInfo(msgspec.Struct, frozen=True, gc=False, cache_hash=True):
    """Metadata stored per registered handler, serializable via msgspec."""

    handler_id: int
    method: str
    path: str
    handler_name: str
    sync_to_thread: bool = False


class Vertebra:
    """High-performance application container for routing, DI, procedures, plugins, and lifecycle hooks."""

    __slots__ = (
        "_after_exception",
        "_before_send",
        "_controllers",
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
        "_exception_handlers",
        "_guards",
        "_handler_index",
        "_handlers",
        "_mounts",
        "_openapi_builder",
        "_openapi_config",
        "_opt",
        "_parameters",
        "_plugins",
        "_procedure_router",
        "_route_di_registries",
        "_routers",
        "_routes",
        "_shutdown_hooks",
        "_startup_hooks",
        "_state",
        "_stores",
        "_tags",
        "_type_encoders",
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
        parameters: ParametersInput = None,
        tags: Sequence[str] = (),
        on_app_init: Sequence[Callable[[AppConfig], AppConfig]] = (),
        discovery_documents: Sequence[Any] = (),
        on_app_ready: Sequence[Callable[[Any], None]] = (),
        debug: bool = False,
        cross_origin_isolation: CrossOriginIsolationMode | CrossOriginIsolationPolicy = "off",
    ) -> None:
        """Initialize a Vertebra application via the mutable AppConfig and plugin pipeline."""
        initial_parameters = list(coerce_layer_parameters(parameters))
        app_config = AppConfig(
            route_handlers=list(route_handlers),
            dependencies=coerce_dependencies(dependencies),
            dependency_scopes=tuple(dependency_scopes),
            di_check_graph_divergence=di_check_graph_divergence,
            di_check_graph_divergence_ignore=list(di_check_graph_divergence_ignore),
            guards=list(guards) if guards else [],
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
            opt=dict(opt) if opt else {},
            parameters=initial_parameters,
            debug=bool(debug),
            cross_origin_isolation=cross_origin_isolation,
            tags=list(tags),
            on_app_init=list(on_app_init),
            discovery_documents=list(discovery_documents),
            on_app_ready=list(on_app_ready),
        )

        if not any(isinstance(plugin, MsgspecDIPlugin) for plugin in app_config.plugins):
            app_config.plugins.append(MsgspecDIPlugin())

        openapi_plugin_cls: Any = None
        if app_config.openapi_config is not None:
            openapi_mod = ensure_module("vertebra.framework.openapi")
            openapi_plugin_cls = getattr(openapi_mod, "OpenAPIPlugin", None)
            if openapi_plugin_cls is not None and not any(
                isinstance(plugin, openapi_plugin_cls) for plugin in app_config.plugins
            ):
                app_config.plugins.append(openapi_plugin_cls(app_config.openapi_config))

        for hook in list(app_config.on_app_init):
            updated = hook(app_config)
            if isinstance(updated, AppConfig):
                app_config = updated

        app_config = _run_dynamic_plugin_init(app_config, seen=set())

        self._debug: bool = bool(app_config.debug)
        self._cross_origin_isolation = (
            app_config.cross_origin_isolation
            if isinstance(app_config.cross_origin_isolation, CrossOriginIsolationPolicy)
            else CrossOriginIsolationPolicy(mode=app_config.cross_origin_isolation)
        )
        self._welcome_route_active: bool = False
        self._routers: list[Router] = []
        self._controllers: list[type[Controller] | Controller] = []
        self._routes: list[Route] = []
        self._databases: list[Any] = []
        self._plugins: PluginRegistry = PluginRegistry(app_config.plugins)
        self._startup_hooks: list[LifecycleHook] = list(app_config.on_startup)
        self._shutdown_hooks: list[LifecycleHook] = list(app_config.on_shutdown)
        self._state: State = State(app_config.state)
        self._stores: dict[str, Any] = dict(app_config.stores)
        self._handler_index: dict[int, HandlerInfo] = {}
        self._handlers: dict[int, Callable[..., Any]] = {}
        self._mounts: list[tuple[str, Any, str]] = []
        self._discovery_documents: dict[str, DiscoveryDocument] = {}
        self._openapi_config: Any = app_config.openapi_config
        self._openapi_builder: Any = None
        self._dependencies: dict[DependencyKey, Provider] = coerce_dependencies(app_config.dependencies)
        self._di_check_graph_divergence: Literal["warn", "raise", False] = app_config.di_check_graph_divergence
        self._di_check_graph_divergence_ignore: frozenset[DependencyKey] = frozenset(
            app_config.di_check_graph_divergence_ignore
        )
        resolved_scopes = tuple(app_config.dependency_scopes) if app_config.dependency_scopes else DEFAULT_SCOPES
        self._dependency_registry: DIRegistry = _build_app_registry(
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
        self._exception_handlers: dict[int | type[Exception], Callable[..., Any]] = dict(app_config.exception_handlers)
        self._after_exception: tuple[Callable[..., Any], ...] = tuple(app_config.after_exception)
        self._before_send: tuple[Callable[..., Any], ...] = tuple(app_config.before_send)
        self._type_encoders: dict[Any, Callable[[Any], Any]] = dict(app_config.type_encoders)
        self._opt: dict[str, Any] = dict(app_config.opt)
        self._parameters: LayerParameters = coerce_layer_parameters(app_config.parameters)
        self._tags: tuple[str, ...] = tuple(app_config.tags)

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
                openapi_mod = ensure_module("vertebra.framework.openapi")
                openapi_plugin_cls = getattr(openapi_mod, "OpenAPIPlugin", None)
            has_openapi_plugin = openapi_plugin_cls is not None and any(
                isinstance(plugin, openapi_plugin_cls) for plugin in self._plugins
            )
            if not has_openapi_plugin:
                self.enable_docs(app_config.openapi_config)

    @property
    def cross_origin_isolation(self) -> CrossOriginIsolationPolicy:
        """Return the configured isolation policy for the frontend serving boundary."""
        return self._cross_origin_isolation

    @property
    def routes(self) -> tuple[Route, ...]:
        """Return all registered route definitions in registration order."""
        return tuple(self._routes)

    @property
    def state(self) -> State:
        """Return mutable application state shared with plugins, lifespan hooks, and worker runners."""
        return self._state

    @property
    def routers(self) -> tuple[Router, ...]:
        """Return all registered routers."""
        return tuple(self._routers)

    @property
    def controllers(self) -> tuple[type[Controller] | Controller, ...]:
        """Return all registered Controllers."""
        return tuple(self._controllers)

    @property
    def procedures(self) -> dict[str, Procedure]:
        """Return all registered RPC Procedures keyed by name."""
        return self._procedure_router.procedures

    @property
    def procedure_router(self) -> ProcedureRouter:
        """Return the application's primary ProcedureRouter."""
        return self._procedure_router

    @property
    def dependency_registry(self) -> DIRegistry:
        """Return the application's frozen root DIRegistry."""
        return self._dependency_registry

    @property
    def dependency_context(self) -> DIContext | None:
        """Return the application's root app-scoped DIContext, or None when 'app' scope is omitted."""
        return self._dependency_context

    @property
    def di_check_graph_divergence(self) -> Literal["warn", "raise", False]:
        """Return the configured shared-scope DI graph divergence policy."""
        return self._di_check_graph_divergence

    @property
    def di_check_graph_divergence_ignore(self) -> frozenset[DependencyKey]:
        """Return dependency keys excluded from shared-scope DI graph divergence checks."""
        return self._di_check_graph_divergence_ignore

    @property
    def opt(self) -> dict[str, Any]:
        """Return application-level custom metadata dictionary."""
        return dict(self._opt)

    @property
    def parameters(self) -> LayerParameters:
        """Return application-level sequence-only layer parameter declarations."""
        return self._parameters

    @property
    def dependencies(self) -> dict[DependencyKey, Provider]:
        """Return application-level dependency providers."""
        return dict(self._dependencies)

    @property
    def dependency_scopes(self) -> tuple[str, ...]:
        """Return configured dependency resolution scope names."""
        return self._dependency_scopes

    @property
    def guards(self) -> tuple[Callable[..., Any], ...]:
        """Return application-level guard callables."""
        return self._guards

    @property
    def exception_handlers(self) -> dict[int | type[Exception], Callable[..., Any]]:
        """Return registered exception handlers keyed by status code or exception type."""
        return dict(self._exception_handlers)

    @property
    def after_exception(self) -> tuple[Callable[..., Any], ...]:
        """Return registered post-exception hook callables."""
        return self._after_exception

    @property
    def before_send(self) -> tuple[Callable[..., Any], ...]:
        """Return registered before-send hook callables."""
        return self._before_send

    @property
    def stores(self) -> dict[str, Any]:
        """Return registered application stores keyed by name."""
        return dict(self._stores)

    @property
    def type_encoders(self) -> dict[Any, Callable[[Any], Any]]:
        """Return registered custom type encoders."""
        return dict(self._type_encoders)

    @property
    def tags(self) -> tuple[str, ...]:
        """Return application-level OpenAPI tags."""
        return self._tags

    @property
    def openapi_config(self) -> Any:
        """Return the configured OpenAPI configuration object, if any."""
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
    def discovery_documents(self) -> tuple[DiscoveryDocument, ...]:
        """Published discovery documents in first-publication order, one per path."""
        return tuple(self._discovery_documents.values())

    def publish_discovery_document(self, document: DiscoveryDocument) -> bool:
        """Store a discovery document and hand it to the ingress when one is running.

        A later document at the same path replaces the earlier one. Mounts register their own
        Python route for the path, which answers whenever the ingress does not hold the document.

        Args:
            document: The document to publish.

        Returns:
            Whether the ingress holds the document after the call.
        """
        self._discovery_documents[document.path] = document
        return discovery_publish(
            document.path,
            document.body,
            document.content_type,
            document.etag,
            document.headers,
            document.preflight_headers,
        )

    @property
    def databases(self) -> tuple[Any, ...]:
        """Return all registered database configurations."""
        return tuple(self._databases)

    @property
    def plugins(self) -> PluginRegistry:
        """Return the immutable bucketed registry of application plugins."""
        return self._plugins

    @property
    def debug(self) -> bool:
        """Return whether debug/development mode is enabled on this Vertebra instance."""
        return self._debug

    def _check_app_divergence(self, left: DIRegistry, right: DIRegistry) -> None:
        """Check two frozen registries for app-scope divergence according to the configured policy."""
        if self._di_check_graph_divergence is False:
            return
        check_divergence(
            (left, right),
            shared_scopes=("app",),
            on_divergence=self._di_check_graph_divergence,
            ignore=self._di_check_graph_divergence_ignore,
        )

    def extend_dependencies(self, dependencies: DependencyInput) -> DIRegistry:
        """Merge additional dependencies into the application's frozen DIRegistry after init."""
        coerced = coerce_dependencies(dependencies)
        if not coerced:
            return self._dependency_registry
        new_registry = self._dependency_registry.merge(coerced, di_plugins=self._plugins.di, name="app").freeze()
        if "app" in self._dependency_scopes:
            for route_reg in self._route_di_registries:
                self._check_app_divergence(new_registry, route_reg)
        if self._dependency_context is not None:
            self._dependency_context.rebind_registry(new_registry)
        self._dependency_registry = new_registry
        self._dependencies.update(coerced)
        self._procedure_router._di_registry = new_registry
        return new_registry

    def add_route(self, route: Route) -> None:
        """Append a single Route definition, bind its DI registry, index its handler, and notify plugins."""
        route_exception_handlers: dict[int | type[Exception], ExceptionHandler] = dict(route.exception_handlers)
        route_opt: dict[str, Any] = dict(route.opt)
        route_parameters: LayerParameters = route.parameters
        route_type_encoders: dict[Any, Callable[[Any], Any]] = dict(route.type_encoders)
        has_app_layer = bool(
            self._dependencies
            or self._guards
            or self._exception_handlers
            or self._opt
            or self._parameters
            or self._type_encoders
        )
        effective_route = (
            route.with_context(
                dependencies=self._dependencies,
                guards=self._guards,
                exception_handlers=self._exception_handlers,
                opt=self._opt,
                parameters=self._parameters,
                type_encoders=self._type_encoders,
            )
            if has_app_layer
            else route
        )
        route_registry = self._dependency_registry.merge(
            effective_route.dependencies,
            name=f"{effective_route.method} {effective_route.path}",
        ).freeze()
        if "app" in self._dependency_scopes:
            self._check_app_divergence(route_registry, self._dependency_registry)
            for existing_registry in self._route_di_registries:
                self._check_app_divergence(route_registry, existing_registry)

        req_scope_index: int | None = None
        if "request" in self._dependency_scopes:
            active_req_seeds = tuple(
                key
                for key in (Request, SecurityContext, Principal)
                if key in route_registry.providers and route_registry.providers[key].is_seed
            )
            req_scope_index = route_registry.validate_scope(
                "request",
                parent_scope="app" if self._dependency_context is not None else None,
                seed_keys=active_req_seeds,
            )

        handler_scope_index: int | None = None
        if "handler" in self._dependency_scopes:
            handler_parent: str | None = (
                "request"
                if "request" in self._dependency_scopes
                else ("app" if self._dependency_context is not None else None)
            )
            handler_scope_index = route_registry.validate_scope(
                "handler",
                parent_scope=handler_parent,
            )

        method_upper = effective_route.method.upper()
        if effective_route.path == "/" and method_upper in {"GET", "ANY"} and self._welcome_route_active:
            welcome_id = _make_handler_id("GET", "/")
            self._handler_index.pop(welcome_id, None)
            self._handlers.pop(welcome_id, None)
            self._welcome_route_active = False
        self._route_di_registries.append(route_registry)
        self._routes.append(effective_route)
        handler_id = _make_handler_id(effective_route.method, effective_route.path)
        info = HandlerInfo(
            handler_id=handler_id,
            method=method_upper,
            path=effective_route.path,
            handler_name=getattr(effective_route.handler, "__qualname__", repr(effective_route.handler)),
            sync_to_thread=effective_route.sync_to_thread,
        )
        self._handler_index[handler_id] = info
        handler_fn = _wrap_registered_handler(effective_route.handler)
        wrapped = cast("Any", handler_fn)
        wrapped.__vertebra_bound_route__ = effective_route
        wrapped.__vertebra_route_exception_handlers__ = route_exception_handlers
        wrapped.__vertebra_route_guards__ = route.guards
        wrapped.__vertebra_route_opt__ = route_opt
        wrapped.__vertebra_route_parameters__ = route_parameters
        wrapped.__vertebra_route_type_encoders__ = route_type_encoders
        wrapped.__vertebra_app_hooks__ = (
            self._after_exception,
            self._before_send,
            self._debug,
            dict(effective_route.type_encoders),
        )
        wrapped.__vertebra_di_registry__ = route_registry
        wrapped.__vertebra_app_di_context__ = self._dependency_context
        wrapped.__vertebra_request_scope_index__ = req_scope_index
        wrapped.__vertebra_handler_scope_index__ = handler_scope_index
        self._handlers[handler_id] = handler_fn
        for plugin in self._plugins.receive_route:
            plugin.receive_route(effective_route)

    def register(self, target: Any) -> Any:
        """Register a Router, Controller, ProcedureRouter, Procedure, Route, plugin, or decorated callable."""
        if isinstance(target, Route):
            self.add_route(target)
            return target

        if isinstance(target, Router):
            self._routers.append(target)
            for route in target.routes:
                self.add_route(route)
            for proc in target.procedures:
                self._register_procedure_and_mount(proc, prefix=self._procedure_router.prefix)
            return target

        if isinstance(target, ProcedureRouter):
            for proc in target.procedures.values():
                self._register_procedure_and_mount(proc, prefix=target.prefix)
            return target

        if isinstance(target, Procedure):
            self._register_procedure_and_mount(target, prefix=self._procedure_router.prefix)
            return target

        if isinstance(target, Controller):
            self._controllers.append(target)
            ctrl_cls = type(target)
            for route in ctrl_cls.get_routes(target):
                self.add_route(route)
            for proc in ctrl_cls.get_procedures(target):
                self._register_procedure_and_mount(proc, prefix=self._procedure_router.prefix)
            return target

        if isinstance(target, type) and issubclass(target, Controller):
            self._controllers.append(target)
            ctrl_type: type[Controller] = target
            for route in ctrl_type.get_routes(None):
                self.add_route(route)
            for proc in ctrl_type.get_procedures(None):
                self._register_procedure_and_mount(proc, prefix=self._procedure_router.prefix)
            return target

        if callable(target):
            routes = getattr(target, "__vertebra_routes__", None)
            if routes:
                for route in routes:
                    self.add_route(route)
                return target

        provide_session = getattr(target, "provide_session", None)
        provide_connection = getattr(target, "provide_connection", None)
        if provide_session is not None or provide_connection is not None:
            self._databases.append(target)
            bind_key = getattr(target, "bind_key", None)
            session_key = f"{bind_key}_session" if bind_key and bind_key != "default" else "db_session"
            conn_key = f"{bind_key}_connection" if bind_key and bind_key != "default" else "db_connection"
            added_db_deps: dict[DependencyKey, Provider | Callable[..., Any]] = {}
            if session_key not in self._dependencies and provide_session is not None:
                added_db_deps[session_key] = provide_session
            if conn_key not in self._dependencies and provide_connection is not None:
                added_db_deps[conn_key] = provide_connection
            if added_db_deps:
                self.extend_dependencies(added_db_deps)
            return target

        if _is_plugin(target):
            self._register_plugin(target)
            return target

        msg = "register expects a Router, Controller, ProcedureRouter, Procedure, Route, plugin, or decorated handler"
        raise TypeError(msg)

    def _register_plugin(self, target: Any) -> None:
        """Imperatively register a plugin after init, expanding children and replaying hooks."""
        existing_plugin_ids = {id(plugin) for plugin in self._plugins}
        live_config = AppConfig(
            route_handlers=[],
            dependencies=dict(self._dependencies),
            dependency_scopes=self._dependency_scopes,
            di_check_graph_divergence=self._di_check_graph_divergence,
            di_check_graph_divergence_ignore=list(self._di_check_graph_divergence_ignore),
            guards=list(self._guards),
            exception_handlers=dict(self._exception_handlers),
            after_exception=list(self._after_exception),
            before_send=list(self._before_send),
            on_startup=list(self._startup_hooks),
            on_shutdown=list(self._shutdown_hooks),
            plugins=[*self._plugins.plugins, target],
            state=dict(self._state),
            stores=dict(self._stores),
            openapi_config=self._openapi_config,
            type_encoders=dict(self._type_encoders),
            opt=dict(self._opt),
            parameters=list(self._parameters),
            debug=self._debug,
            cross_origin_isolation=self._cross_origin_isolation,
            tags=list(self._tags),
            on_app_init=[],
            discovery_documents=[],
            on_app_ready=[],
        )

        live_config = _run_dynamic_plugin_init(live_config, seen=set(existing_plugin_ids))

        new_plugins = PluginRegistry(live_config.plugins)
        added_deps: dict[DependencyKey, Provider | Callable[..., Any]] = {
            key: prov
            for key, prov in live_config.dependencies.items()
            if key not in self._dependencies or self._dependencies[key] is not prov
        }
        prev_plugins = self._plugins
        self._plugins = new_plugins
        try:
            if added_deps:
                self.extend_dependencies(added_deps)
            elif len(new_plugins.di) != len(prev_plugins.di):
                new_registry = self._dependency_registry.merge(di_plugins=new_plugins.di, name="app").freeze()
                if "app" in self._dependency_scopes:
                    for route_reg in self._route_di_registries:
                        self._check_app_divergence(new_registry, route_reg)
                if self._dependency_context is not None:
                    self._dependency_context.rebind_registry(new_registry)
                self._dependency_registry = new_registry
                self._procedure_router._di_registry = new_registry
        except Exception:
            self._plugins = prev_plugins
            raise

        prev_guards = self._guards
        prev_exception_handlers = dict(self._exception_handlers)
        prev_after_exception = self._after_exception
        prev_before_send = self._before_send
        prev_type_encoders = dict(self._type_encoders)
        prev_opt = dict(self._opt)
        prev_parameters = self._parameters
        prev_debug = self._debug

        self._state.update(live_config.state)
        self._dependency_scopes = self._dependency_registry.scopes
        self._di_check_graph_divergence = live_config.di_check_graph_divergence
        self._di_check_graph_divergence_ignore = frozenset(live_config.di_check_graph_divergence_ignore)
        self._guards = tuple(live_config.guards)
        self._exception_handlers = dict(live_config.exception_handlers)
        self._after_exception = tuple(live_config.after_exception)
        self._before_send = tuple(live_config.before_send)
        self._startup_hooks = list(live_config.on_startup)
        self._shutdown_hooks = list(live_config.on_shutdown)
        self._stores.update(live_config.stores)
        self._type_encoders = dict(live_config.type_encoders)
        self._opt = dict(live_config.opt)
        self._parameters = coerce_layer_parameters(live_config.parameters)
        self._tags = tuple(live_config.tags)
        self._openapi_config = live_config.openapi_config
        self._debug = bool(live_config.debug)
        self._cross_origin_isolation = (
            live_config.cross_origin_isolation
            if isinstance(live_config.cross_origin_isolation, CrossOriginIsolationPolicy)
            else CrossOriginIsolationPolicy(mode=live_config.cross_origin_isolation)
        )

        if self._guards != prev_guards:
            self._procedure_router.rebind_guards(self._guards)

        if (
            self._guards != prev_guards
            or self._exception_handlers != prev_exception_handlers
            or self._after_exception != prev_after_exception
            or self._before_send != prev_before_send
            or self._type_encoders != prev_type_encoders
            or self._opt != prev_opt
            or self._parameters != prev_parameters
            or self._debug != prev_debug
        ):
            self._refresh_bound_route_metadata()

        newly_added_receive_route = [
            plugin for plugin in self._plugins.receive_route if id(plugin) not in existing_plugin_ids
        ]
        if newly_added_receive_route:
            for existing_route in list(self._routes):
                for plugin in newly_added_receive_route:
                    plugin.receive_route(existing_route)

        for doc in live_config.discovery_documents:
            self.publish_discovery_document(doc)

        for item in live_config.route_handlers:
            self.register(item)

        for callback in live_config.on_app_ready:
            callback(self)

    def _refresh_bound_route_metadata(self) -> None:
        """Rebind app guards, exception handlers, opt, parameters, and type_encoders around route-own values."""
        updated_routes_by_old_id: dict[int, Route] = {}
        for handler_fn in self._handlers.values():
            wrapped = cast("Any", handler_fn)
            bound_route = getattr(wrapped, "__vertebra_bound_route__", None)
            if not isinstance(bound_route, Route):
                continue
            route_exc = getattr(wrapped, "__vertebra_route_exception_handlers__", None)
            merged_exc: dict[int | type[Exception], ExceptionHandler] = dict(self._exception_handlers)
            if isinstance(route_exc, Mapping):
                merged_exc.update(route_exc)
            route_guards = getattr(wrapped, "__vertebra_route_guards__", None)
            merged_guards = (*self._guards, *route_guards) if isinstance(route_guards, tuple) else bound_route.guards
            route_opt = getattr(wrapped, "__vertebra_route_opt__", None)
            merged_opt: dict[str, Any] = (
                {**self._opt, **route_opt} if isinstance(route_opt, Mapping) else dict(bound_route.opt)
            )
            route_params = getattr(wrapped, "__vertebra_route_parameters__", None)
            merged_params = (
                route_params.over(self._parameters)
                if isinstance(route_params, LayerParameters)
                else bound_route.parameters
            )
            route_encoders = getattr(wrapped, "__vertebra_route_type_encoders__", None)
            merged_encoders: dict[Any, Callable[[Any], Any]] = (
                {**self._type_encoders, **route_encoders}
                if isinstance(route_encoders, Mapping)
                else dict(bound_route.type_encoders)
            )
            updated_route = msgspec.structs.replace(
                bound_route,
                guards=merged_guards,
                exception_handlers=merged_exc,
                opt=merged_opt,
                parameters=merged_params,
                type_encoders=merged_encoders,
            )
            wrapped.__vertebra_bound_route__ = updated_route
            wrapped.__vertebra_app_hooks__ = (
                self._after_exception,
                self._before_send,
                self._debug,
                dict(merged_encoders),
            )
            updated_routes_by_old_id[id(bound_route)] = updated_route

        if updated_routes_by_old_id:
            for idx, existing_route in enumerate(self._routes):
                replacement = updated_routes_by_old_id.get(id(existing_route))
                if replacement is not None:
                    self._routes[idx] = replacement

    @contextlib.contextmanager
    def lifespan(self) -> Iterator[None]:
        """Enter server_lifespan context managers for all registered CLI/server plugins."""
        with contextlib.ExitStack() as stack:
            for plugin in self._plugins:
                lifespan_fn = getattr(plugin, "server_lifespan", None)
                if callable(lifespan_fn):
                    cm = lifespan_fn(self)
                    if hasattr(cm, "__enter__"):
                        stack.enter_context(cast("contextlib.AbstractContextManager[Any]", cm))
            yield

    async def call_procedure(self, name: str, payload: Any = None, *, request: Any = None) -> Any:
        """Invoke a registered RPC Procedure by name using the application's DI registry and app context."""
        return await self._procedure_router.call(
            name,
            payload,
            request=request,
            di_registry=self._dependency_registry,
            app_di_context=self._dependency_context,
        )

    def route(
        self,
        path: str,
        *,
        http_method: str | Sequence[str],
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a handler for one or more HTTP methods."""
        methods = (http_method,) if isinstance(http_method, str) else tuple(http_method)
        if not methods:
            msg = "route() requires at least one HTTP method"
            raise ValueError(msg)
        normalized = _normalize_path(path)
        coerced_params = coerce_layer_parameters(parameters)

        def decorator(handler: Callable[..., Any]) -> Callable[..., Any]:
            segments = _compile_path_template(normalized)
            for method in methods:
                self.add_route(
                    Route(
                        method=method.upper(),
                        path=normalized,
                        handler=handler,
                        segments=segments,
                        sync_to_thread=sync_to_thread,
                        dependencies=coerce_dependencies(dependencies),
                        guards=tuple(guards) if guards else (),
                        tags=tuple(tags),
                        status_code=status_code,
                        exception_handlers=dict(exception_handlers) if exception_handlers else {},
                        opt=dict(opt) if opt else {},
                        parameters=coerced_params,
                        type_encoders=dict(type_encoders) if type_encoders else {},
                    )
                )
            return handler

        return decorator

    def get(
        self,
        path: str,
        *,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a GET handler."""
        return self._route(
            "GET",
            path,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            tags=tags,
            status_code=status_code,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
        )

    def post(
        self,
        path: str,
        *,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a POST handler."""
        return self._route(
            "POST",
            path,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            tags=tags,
            status_code=status_code,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
        )

    def put(
        self,
        path: str,
        *,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a PUT handler."""
        return self._route(
            "PUT",
            path,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            tags=tags,
            status_code=status_code,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
        )

    def delete(
        self,
        path: str,
        *,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a DELETE handler."""
        return self._route(
            "DELETE",
            path,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            tags=tags,
            status_code=status_code,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
        )

    def patch(
        self,
        path: str,
        *,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a PATCH handler."""
        return self._route(
            "PATCH",
            path,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            tags=tags,
            status_code=status_code,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
        )

    def head(
        self,
        path: str,
        *,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a HEAD handler."""
        return self._route(
            "HEAD",
            path,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            tags=tags,
            status_code=status_code,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
        )

    def options(
        self,
        path: str,
        *,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register an OPTIONS handler."""
        return self._route(
            "OPTIONS",
            path,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            tags=tags,
            status_code=status_code,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
        )

    def mount(
        self,
        prefix: str,
        sub_app: Any,
        *,
        protocol: str = "auto",
        lazy: bool = True,
    ) -> None:
        """Mount a WSGI, ASGI, or RSGI sub-application under a path prefix.

        Args:
            prefix: URL path prefix where the sub-application is mounted.
            sub_app: Live sub-application object or a ``module:attr`` / ``module:factory()``
                import specification string.
            protocol: Gateway protocol (``"auto"``, ``"asgi"``, ``"wsgi"``, or ``"rsgi"``).
            lazy: When ``True`` (default) and ``sub_app`` is an import string, defer
                importing until worker startup. When ``False``, resolve immediately.
        """
        norm_prefix = _normalize_prefix(prefix)
        resolved_sub_app = sub_app
        if isinstance(sub_app, str):
            validated = validate_mount_target_spec(sub_app, prefix=norm_prefix or "/")
            resolved_sub_app = validated if lazy else resolve_mount_target(validated, prefix=norm_prefix or "/")
        if norm_prefix in {"", "/"} and self._welcome_route_active:
            welcome_id = _make_handler_id("GET", "/")
            self._handler_index.pop(welcome_id, None)
            self._handlers.pop(welcome_id, None)
            self._welcome_route_active = False
        self._mounts.append((norm_prefix, resolved_sub_app, protocol))

    def ensure_dev_welcome_route(self, *, force_dev: bool = False) -> bool:
        """Register the development welcome route on unclaimed ``GET /`` when debug or ``VERTEBRA_DEV`` is active."""
        dev_env = os.environ.get("VERTEBRA_DEV", "").strip().lower() in {"1", "true", "yes", "on"}
        is_dev = bool(force_dev or self._debug or dev_env)
        has_user_get_root = any(route.path == "/" and route.method.upper() in {"GET", "ANY"} for route in self._routes)
        has_root_mount = any(prefix in {"", "/"} for prefix, _, _ in self._mounts)
        has_frontend_root = (
            self._cross_origin_isolation.mode != "off"
            and self._cross_origin_isolation.frontend_prefix == "/"
            and bool(os.environ.get("VERTEBRA_VITE_PROXY") or os.environ.get("VERTEBRA_STATIC_DIR"))
        )
        welcome_id = _make_handler_id("GET", "/")

        if not is_dev or has_user_get_root or has_root_mount or has_frontend_root:
            if self._welcome_route_active:
                if not any(route.path == "/" and route.method.upper() == "GET" for route in self._routes):
                    self._handler_index.pop(welcome_id, None)
                    self._handlers.pop(welcome_id, None)
                self._welcome_route_active = False
            return False

        if self._welcome_route_active and welcome_id in self._handlers:
            return True

        welcome_handler = WelcomePageRenderer.make_handler(self)
        self._handler_index[welcome_id] = HandlerInfo(
            handler_id=welcome_id,
            method="GET",
            path="/",
            handler_name="WelcomePageRenderer.handle_welcome",
            sync_to_thread=False,
        )
        self._handlers[welcome_id] = welcome_handler
        self._welcome_route_active = True
        return True

    def enable_docs(self, config: Any = None) -> Any:
        """Enable OpenAPI schema and configured interactive documentation portals."""
        openapi_mod = ensure_module("vertebra.framework.openapi")
        cfg = config or openapi_mod.OpenAPIConfig()
        builder = openapi_mod.OpenAPISpecBuilder.from_app(self, config=cfg)
        self._openapi_config = cfg
        self._openapi_builder = builder

        @self.get(cfg.schema_path)
        def _openapi_schema() -> dict[str, Any]:
            return cast("dict[str, Any]", builder.build())

        _openapi_schema.__name__ = "openapi_schema"
        _openapi_schema.__qualname__ = "Vertebra.openapi_schema"
        schema_id = _make_handler_id("GET", cfg.schema_path)
        if schema_id in self._handler_index:
            prev = self._handler_index[schema_id]
            self._handler_index[schema_id] = HandlerInfo(
                handler_id=prev.handler_id,
                method=prev.method,
                path=prev.path,
                handler_name="Vertebra.openapi_schema",
                sync_to_thread=prev.sync_to_thread,
            )

        for docs_path, docs_html in cfg.render_docs_routes().items():

            def _make_docs_handler(html_payload: str, route_label: str) -> Callable[[], Response]:
                html_bytes = html_payload.encode("utf-8")

                def _docs_handler() -> Response:
                    return Response(200, html_bytes, [("content-type", "text/html; charset=utf-8")])

                slug = route_label.strip("/").replace("/", "_") or "docs"
                _docs_handler.__name__ = f"docs_{slug}"
                _docs_handler.__qualname__ = f"Vertebra.docs_{slug}"
                return _docs_handler

            self.get(docs_path)(_make_docs_handler(docs_html, docs_path))

        return builder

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
        """Execute all registered startup hooks sequentially and initialize database pools."""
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
            for store in self._stores.values():
                close_store_fn = getattr(store, "aclose", None) or getattr(store, "close", None)
                if callable(close_store_fn):
                    res = close_store_fn()
                    if inspect.isawaitable(res):
                        await res
        finally:
            if self._dependency_context is not None:
                await self._dependency_context.aclose()

    def _register_procedure_and_mount(self, proc: Procedure, *, prefix: str) -> None:
        """Register a Procedure in the app's ProcedureRouter and mount its HTTP and gRPC endpoints."""
        bound = self._procedure_router.register(proc)
        norm_prefix = _normalize_prefix(prefix) or "/_rpc"
        rpc_path = f"{norm_prefix}/{bound.name}"
        grpc_path = f"/vertebra.rpc.ProcedureService/{bound.name}"
        proc_name = bound.name

        async def _rpc_http_handler(request: Request) -> Any:
            has_zero_copy = hasattr(request, "decode_msgspec") or hasattr(request, "body_view")
            payload = None if has_zero_copy else (getattr(request, "body", None) or None)
            result = await self._procedure_router.call(
                proc_name,
                payload,
                request=request,
                di_registry=self._dependency_registry,
                app_di_context=self._dependency_context,
            )
            headers_obj = getattr(request, "headers", None)
            req_ct = (
                headers_obj.get("content-type") if headers_obj is not None and hasattr(headers_obj, "get") else None
            )
            if req_ct and str(req_ct).startswith("application/grpc"):
                ct_str = str(req_ct)
                frame_mv = encode_grpc_frame_into(result, format=ct_str)
                return Response.from_buffer(
                    200,
                    frame_mv,
                    [("content-type", ct_str), ("grpc-status", "0")],
                    getattr(request, "request_id", 0),
                )
            return result

        _rpc_http_handler.__name__ = f"rpc_{proc_name}"
        _rpc_http_handler.__qualname__ = f"Vertebra.rpc_{proc_name}"
        self.add_route(Route(method="POST", path=rpc_path, handler=_rpc_http_handler, tags=("rpc",)))
        self.add_route(Route(method="POST", path=grpc_path, handler=_rpc_http_handler, tags=("rpc", "grpc")))
        if bound.kind == "query":
            self.add_route(Route(method="GET", path=rpc_path, handler=_rpc_http_handler, tags=("rpc",)))

    def _route(
        self,
        method: str,
        path: str,
        *,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Create and register a Route on this Vertebra instance."""
        return self.route(
            path,
            http_method=method,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            tags=tags,
            status_code=status_code,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
        )

    @staticmethod
    async def _run_hooks(hooks: list[LifecycleHook]) -> None:
        """Execute sync or async lifecycle hooks in order."""
        for hook in hooks:
            result = hook()
            if inspect.isawaitable(result):
                await result


def _wrap_registered_handler(handler_fn: Callable[..., Any]) -> Callable[..., Any]:
    """Keep registration metadata separate from the original callable's attributes."""
    if inspect.iscoroutinefunction(handler_fn):

        @functools.wraps(handler_fn, updated=())
        async def _async_wrapper(*args: Any, **kwargs: Any) -> Any:
            return await handler_fn(*args, **kwargs)

        return _async_wrapper

    @functools.wraps(handler_fn, updated=())
    def _sync_wrapper(*args: Any, **kwargs: Any) -> Any:
        return handler_fn(*args, **kwargs)

    return _sync_wrapper
