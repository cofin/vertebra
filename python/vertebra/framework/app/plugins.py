"""Build the dependency registry and apply application plugins."""

from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, cast

import msgspec

from vertebra._vertebra import Request
from vertebra.di import (
    DependencyKey,
    DIRegistry,
    Provider,
    check_divergence,
)
from vertebra.framework.app import core, routing
from vertebra.framework.config import AppConfig, CrossOriginIsolationPolicy
from vertebra.framework.params import coerce_layer_parameters
from vertebra.framework.plugins import (
    CLIPluginProtocol,
    DIPlugin,
    InitPluginProtocol,
    OpenAPISchemaPlugin,
    PluginRegistry,
    ReceiveRoutePlugin,
    SerializationPlugin,
)
from vertebra.framework.routing.router import Route, merge_layer_auth_opt
from vertebra.framework.routing.websocket import WebSocket
from vertebra.framework.security import Principal, SecurityContext
from vertebra.framework.security.policy import AUTH_OPT_KEY, RUNTIME_PLAN_OPT_KEY, AuthenticationPolicy
from vertebra.framework.security.principal import AuthorizationSnapshot
from vertebra.framework.security.websocket import WebSocketConnectAuthorization
from vertebra.framework.stores import MemoryStore, acquire_shared_stores

if TYPE_CHECKING:
    from vertebra.framework.app.core import Vertebra
    from vertebra.framework.exceptions import ExceptionHandler

__all__ = (
    "build_app_registry",
    "check_app_divergence",
    "is_plugin",
    "refresh_bound_route_metadata",
    "register_plugin",
    "run_dynamic_plugin_init",
)


def build_app_registry(
    dependencies: Mapping[DependencyKey, Provider],
    *,
    scopes: Sequence[str],
    di_plugins: Sequence[Any],
) -> DIRegistry:
    """Build and freeze the root application DIRegistry with framework seeds and user overrides."""
    registry = DIRegistry(name="app", providers=(), scopes=scopes, di_plugins=di_plugins)
    if "app" in registry.scopes:
        registry.register_seed(core.Vertebra, scope="app")
        registry.register_seed(core.State, scope="app")
    if "request" in registry.scopes:
        registry.register_seed(Request, scope="request")
        registry.register_seed(Route, scope="request")
        registry.register_seed(SecurityContext, scope="request")
        registry.register_seed(Principal, scope="request")
        registry.register_seed(AuthorizationSnapshot, scope="request")
        registry.register(Provider(routing.websocket_from_state, key=WebSocket, scope="request", sync_to_thread=False))
        registry.register(
            Provider(
                routing.connect_authorization_from_state,
                key=WebSocketConnectAuthorization,
                scope="request",
                sync_to_thread=False,
            )
        )
    if dependencies:
        registry.register_many(dependencies)
    return registry.freeze()


def check_app_divergence(app: "Vertebra", left: DIRegistry, right: DIRegistry) -> None:
    """Check two frozen registries for app-scope divergence according to the configured policy."""
    if app._di_check_graph_divergence is False:
        return
    check_divergence(
        (left, right),
        scopes=("app",),
        ignore=app._di_check_graph_divergence_ignore,
        raise_on_divergence=app._di_check_graph_divergence == "raise",
    )


def is_plugin(target: Any) -> bool:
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


def refresh_bound_route_metadata(app: "Vertebra") -> None:
    """Rebind app guards, exception handlers, opt, parameters, and type_encoders around route-own values."""
    updated_routes_by_old_id: dict[int, Route] = {}
    for handler_id, layers in app._route_layers.items():
        handler_fn = app._handlers.get(handler_id) or app._websocket_handlers.get(handler_id)
        if handler_fn is None:
            continue
        wrapped = cast("Any", handler_fn)
        bound_route: Route = wrapped.__vertebra_bound_route__
        merged_exc: dict[int | type[Exception], ExceptionHandler] = {
            **app._exception_handlers,
            **layers.exception_handlers,
        }
        merged_guards = (*app._guards, *layers.guards)
        merged_opt: dict[str, Any] = {**app._opt, **layers.opt}
        if RUNTIME_PLAN_OPT_KEY in bound_route.opt:
            merged_opt[RUNTIME_PLAN_OPT_KEY] = bound_route.opt[RUNTIME_PLAN_OPT_KEY]
        merged_params = layers.parameters.over(app._parameters)
        merged_encoders: dict[Any, Callable[[Any], Any]] = {**app._type_encoders, **layers.type_encoders}
        updated_route = msgspec.structs.replace(
            bound_route,
            guards=merged_guards,
            exception_handlers=merged_exc,
            opt=merged_opt,
            parameters=merged_params,
            type_encoders=merged_encoders,
            auth=None,
        )
        wrapped.__vertebra_bound_route__ = updated_route
        wrapped.__vertebra_app_hooks__ = (
            app._after_exception,
            app._before_send,
            app._debug,
            dict(merged_encoders),
        )
        updated_routes_by_old_id[id(bound_route)] = updated_route

    if updated_routes_by_old_id:
        for route_list in (app._routes, app._websocket_routes):
            for idx, existing_route in enumerate(route_list):
                replacement = updated_routes_by_old_id.get(id(existing_route))
                if replacement is not None:
                    route_list[idx] = replacement
                    if replacement.name is not None:
                        app._routes_by_name[replacement.name] = replacement


def register_plugin(app: "Vertebra", target: Any) -> None:
    """Imperatively register a plugin after init, expanding children and replaying hooks."""
    existing_plugin_ids = {id(plugin) for plugin in app._plugins}
    live_config = _snapshot_app_config(app, extra_plugins=(target,))

    live_config = run_dynamic_plugin_init(live_config, seen=set(existing_plugin_ids))
    merged_opt = merge_layer_auth_opt(live_config.opt, live_config.auth, layer="Vertebra")

    new_plugins = PluginRegistry(live_config.plugins)
    added_deps: dict[DependencyKey, Provider | Callable[..., Any]] = {
        key: prov
        for key, prov in live_config.dependencies.items()
        if key not in app._dependencies or app._dependencies[key] is not prov
    }
    prev_plugins = app._plugins
    app._plugins = new_plugins
    try:
        if added_deps:
            app.extend_dependencies(added_deps)
        elif len(new_plugins.di) != len(prev_plugins.di):
            new_registry = app._dependency_registry.merge(di_plugins=new_plugins.di, name="app").freeze()
            if "app" in app._dependency_scopes:
                for route_reg in app._route_di_registries:
                    check_app_divergence(app, new_registry, route_reg)
            if app._dependency_context is not None:
                app._dependency_context.rebind_registry(new_registry)
            app._dependency_registry = new_registry
            if app._procedure_router is not None:
                app._procedure_router._di_registry = new_registry
    except Exception:
        app._plugins = prev_plugins
        raise

    prev_guards = app._guards
    prev_exception_handlers = dict(app._exception_handlers)
    prev_after_exception = app._after_exception
    prev_before_send = app._before_send
    prev_type_encoders = dict(app._type_encoders)
    prev_opt = dict(app._opt)
    prev_parameters = app._parameters
    prev_debug = app._debug

    app._state.update(live_config.state)
    app._dependency_scopes = app._dependency_registry.scopes
    app._di_check_graph_divergence = live_config.di_check_graph_divergence
    app._di_check_graph_divergence_ignore = frozenset(live_config.di_check_graph_divergence_ignore)
    app._guards = tuple(live_config.guards)
    app._middleware = tuple(live_config.middleware)
    app._websocket_middleware = tuple(live_config.websocket_middleware)
    app._cors_config = live_config.cors_config
    app._compression_config = live_config.compression_config
    app._proxy_headers_config = live_config.proxy_headers_config
    app._allowed_hosts_config = live_config.allowed_hosts_config
    app._request_logging_config = live_config.request_logging_config
    app._jwks_config = live_config.jwks_config
    app._response_cache_config = live_config.response_cache_config
    app._exception_handlers = dict(live_config.exception_handlers)
    app._after_exception = tuple(live_config.after_exception)
    app._before_send = tuple(live_config.before_send)
    app._startup_hooks = list(live_config.on_startup)
    app._shutdown_hooks = list(live_config.on_shutdown)
    app._stores.update(live_config.stores)
    if app._response_cache_config is not None and app._response_cache_config.store not in app._stores:
        app._stores[app._response_cache_config.store] = MemoryStore()
    acquire_shared_stores(id(app), app._stores.values())
    app._type_encoders = dict(live_config.type_encoders)
    app._opt = merged_opt
    app._parameters = coerce_layer_parameters(live_config.parameters)
    app._tags = tuple(live_config.tags)
    app._openapi_config = live_config.openapi_config
    app._static_mounts = tuple(live_config.static_mounts)
    app._debug = bool(live_config.debug)
    app._cross_origin_isolation = (
        live_config.cross_origin_isolation
        if isinstance(live_config.cross_origin_isolation, CrossOriginIsolationPolicy)
        else CrossOriginIsolationPolicy(mode=live_config.cross_origin_isolation)
    )

    if app._guards != prev_guards and app._procedure_router is not None:
        app._procedure_router.rebind_guards(app._guards)

    if (
        app._guards != prev_guards
        or app._exception_handlers != prev_exception_handlers
        or app._after_exception != prev_after_exception
        or app._before_send != prev_before_send
        or app._type_encoders != prev_type_encoders
        or app._opt != prev_opt
        or app._parameters != prev_parameters
        or app._debug != prev_debug
    ):
        refresh_bound_route_metadata(
            app,
        )

    newly_added_receive_route = [
        plugin for plugin in app._plugins.receive_route if id(plugin) not in existing_plugin_ids
    ]
    if newly_added_receive_route:
        collected_routes = _collect_app_and_mounted_routes(app)
        for existing_route in collected_routes:
            for plugin in newly_added_receive_route:
                plugin.receive_route(existing_route)

    for doc in live_config.discovery_documents:
        app.publish_discovery_document(doc)

    for item in live_config.route_handlers:
        app.register(item)

    for callback in live_config.on_app_ready:
        callback(app)


def run_dynamic_plugin_init(app_config: AppConfig, *, seen: set[int]) -> AppConfig:
    """Run ``on_app_init`` on every uninitialized ``InitPluginProtocol`` in deterministic registration order."""
    while True:
        next_plugin = next((plugin for plugin in app_config.plugins if id(plugin) not in seen), None)
        if next_plugin is None:
            break
        seen.add(id(next_plugin))
        if isinstance(next_plugin, InitPluginProtocol):
            updated: Any = next_plugin.on_app_init(app_config)
            if isinstance(updated, AppConfig):
                app_config = updated
    return app_config


def _collect_app_and_mounted_routes(app: "Vertebra") -> list[Any]:
    """Collect HTTP and WebSocket routes in registration order across ``app`` and mounted ``Vertebra`` sub-apps."""
    routes: list[Any] = []
    visited: set[int] = set()

    def _visit(target: Any) -> None:
        obj_id = id(target)
        if obj_id in visited:
            return
        visited.add(obj_id)
        routes.extend(target._routes)
        routes.extend(target._websocket_routes)
        for _prefix, mounted_app, _protocol in target._mounts:
            if isinstance(mounted_app, core.Vertebra):
                _visit(mounted_app)

    _visit(app)
    return routes


def _snapshot_app_config(app: "Vertebra", *, extra_plugins: Sequence[Any] = ()) -> AppConfig:
    """Build a mutable ``AppConfig`` snapshot from an initialized ``Vertebra`` instance."""
    opt_snapshot = dict(app._opt)
    auth_snapshot = (
        opt_snapshot.pop(AUTH_OPT_KEY) if isinstance(opt_snapshot.get(AUTH_OPT_KEY), AuthenticationPolicy) else None
    )
    return AppConfig(
        route_handlers=[],
        dependencies=dict(app._dependencies),
        dependency_scopes=app._dependency_scopes,
        di_check_graph_divergence=app._di_check_graph_divergence,
        di_check_graph_divergence_ignore=list(app._di_check_graph_divergence_ignore),
        guards=list(app._guards),
        auth=auth_snapshot,
        middleware=list(app._middleware),
        websocket_middleware=list(app._websocket_middleware),
        cors_config=app._cors_config,
        compression_config=app._compression_config,
        proxy_headers_config=app._proxy_headers_config,
        allowed_hosts_config=app._allowed_hosts_config,
        request_logging_config=app._request_logging_config,
        jwks_config=app._jwks_config,
        response_cache_config=app._response_cache_config,
        exception_handlers=dict(app._exception_handlers),
        after_exception=list(app._after_exception),
        before_send=list(app._before_send),
        on_startup=list(app._startup_hooks),
        on_shutdown=list(app._shutdown_hooks),
        plugins=[*app._plugins.plugins, *extra_plugins],
        state=dict(app._state),
        stores=dict(app._stores),
        openapi_config=app._openapi_config,
        type_encoders=dict(app._type_encoders),
        opt=opt_snapshot,
        parameters=list(app._parameters),
        debug=app._debug,
        cross_origin_isolation=app._cross_origin_isolation,
        tags=list(app._tags),
        on_app_init=[],
        discovery_documents=[],
        on_app_ready=[],
        static_mounts=list(app._static_mounts),
    )
