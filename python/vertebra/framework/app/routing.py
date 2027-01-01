"""Compile routes, mount prefixes and WebSocket dependencies."""

import functools
import inspect
import os
import sys
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import parse_qsl

from vertebra._vertebra import Request, Response, TopicSubscription
from vertebra.di import DependencyKey, Provider
from vertebra.di.registry import coerce_dependencies
from vertebra.framework.app import core, plugins
from vertebra.framework.app.offload import RouteLayers
from vertebra.framework.exceptions import (
    ExceptionHandler,
    NotFoundException,
    RouteNameCollisionError,
)
from vertebra.framework.params import coerce_layer_parameters
from vertebra.framework.routing.response_cache import (
    CacheExpiration,
    CompiledRouteCache,
    ResponseCacheConfig,
    validate_cache_expiration,
    validate_cache_key_builder,
)
from vertebra.framework.routing.router import (
    WEBSOCKET_METHOD,
    Controller,
    DependencyInput,
    ParametersInput,
    ResponsesInput,
    Route,
    Router,
    TypeEncodersInput,
    bind_route_path_converters,
    coerce_responses,
    compile_path_template,
    is_servable_websocket_handler,
    merge_layer_auth_opt,
    normalize_path,
    normalize_prefix,
    validate_websocket_options,
    websocket_route_builder,
)
from vertebra.framework.routing.websocket import WEBSOCKET_AUTHORIZATION_STATE_KEY, WEBSOCKET_STATE_KEY, WebSocket
from vertebra.framework.security import Principal, SecurityContext
from vertebra.framework.security.plugin import SECURITY_CONTEXT_STATE_KEY
from vertebra.framework.security.principal import AuthorizationSnapshot
from vertebra.framework.security.websocket import WebSocketConnectAuthorization, WebSocketSecurityConfig
from vertebra.framework.stores import MemoryStore
from vertebra.server.routing.paths import make_handler_id
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module, import_module
from vertebra.utils.serializers import encode_grpc_frame_into, encode_json_bytes

if TYPE_CHECKING:
    from vertebra.framework.app.core import Vertebra
    from vertebra.framework.middleware.pipeline import MiddlewareInput
    from vertebra.framework.security.policy import AuthenticationPolicy

__all__ = (
    "add_route",
    "build_ingress_route_table",
    "build_route",
    "build_websocket_route",
    "check_route_collisions",
    "enable_docs",
    "ensure_dev_welcome_route",
    "mount_subapp",
    "register_procedure_and_mount",
    "register_target",
    "websocket_security_fallbacks",
    "wrap_registered_handler",
)
_RESERVED_HANDLER_ID_BASE: int = 0xFFFE_0000_0000_0000


def normalize_mount_prefix(prefix: str) -> str:
    """Normalize and validate a mount prefix, permitting typed parameter segments.

    Args:
        prefix: Raw mount prefix such as ``"/api"`` or ``"/tenants/{tenant_id:int}"``.

    Returns:
        Empty string for root mounts or a leading-slash path without repeated or trailing slashes.

    Raises:
        ValueError: If any parameter segment contains unmatched braces, empty names, or empty types.
    """
    cleaned = prefix.strip()
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in prefix):
        msg = f"Control characters are not allowed in mount prefix {prefix!r}"
        raise ValueError(msg)
    if "?" in cleaned or "#" in cleaned:
        msg = f"Query strings and fragments are not allowed in mount prefix {prefix!r}"
        raise ValueError(msg)
    if not cleaned:
        return ""
    if not cleaned.startswith("/"):
        cleaned = f"/{cleaned}"
    while "//" in cleaned:
        cleaned = cleaned.replace("//", "/")
    cleaned = cleaned.rstrip("/")
    if not cleaned:
        return ""
    for segment in cleaned[1:].split("/"):
        if "{" not in segment and "}" not in segment:
            continue
        if not (segment.startswith("{") and segment.endswith("}")):
            msg = f"Invalid parameterized mount prefix segment {segment!r} in {prefix!r}"
            raise ValueError(msg)
        inner = segment[1:-1]
        if "{" in inner or "}" in inner:
            msg = f"Nested braces are not allowed in mount prefix segment {segment!r} in {prefix!r}"
            raise ValueError(msg)
        inner = inner.strip()
        if not inner:
            msg = f"Empty parameter segment in mount prefix {prefix!r}"
            raise ValueError(msg)
        if ":" in inner:
            name, param_type = inner.split(":", 1)
            if not name.strip() or not param_type.strip():
                msg = f"Invalid parameter expression {segment!r} in mount prefix {prefix!r}"
                raise ValueError(msg)
    return cleaned


def join_mount_prefix(parent_prefix: str, relative_prefix: str) -> str:
    """Join two normalized mount prefixes without duplicate or trailing slashes."""
    if not parent_prefix:
        return relative_prefix
    if not relative_prefix:
        return parent_prefix
    joined = f"{parent_prefix}{relative_prefix}"
    while "//" in joined:
        joined = joined.replace("//", "/")
    return joined.rstrip("/")


def join_route_path(prefix: str, route_path: str) -> str:
    """Join a normalized mount prefix with a child route path."""
    if not prefix:
        joined = route_path
    elif route_path == "/":
        joined = prefix
    else:
        joined = f"{prefix}{route_path}"
    while "//" in joined:
        joined = joined.replace("//", "/")
    return joined or "/"


def websocket_from_state(request: Request) -> WebSocket:
    """Return the connection a native WebSocket route stored on its handshake request."""
    socket = request.state.get(WEBSOCKET_STATE_KEY)
    if socket is None:
        msg = "WebSocket is available only on WebSocket routes"
        raise ImproperConfigurationError(msg)
    return cast("WebSocket", socket)


def connect_authorization_from_state(request: Request) -> WebSocketConnectAuthorization | None:
    """Return the consumed connect-token authorization of a WebSocket handshake, if any."""
    return cast("WebSocketConnectAuthorization | None", request.state.get(WEBSOCKET_AUTHORIZATION_STATE_KEY))


def _websocket_security_context(request: Request) -> SecurityContext:
    """Return the handshake's cached SecurityContext, or an anonymous one."""
    cached: SecurityContext | None = request.state.get(SECURITY_CONTEXT_STATE_KEY)
    return cached if cached is not None else SecurityContext()


def _websocket_principal(request: Request) -> Principal[Any]:
    """Return the handshake's cached Principal, or an anonymous one."""
    principal = _websocket_security_context(request).principal
    return principal if principal is not None else Principal.anonymous()


def _websocket_authorization(request: Request) -> AuthorizationSnapshot:
    """Return the effective authorization of the handshake's cached SecurityContext."""
    return _websocket_security_context(request).effective_authorization


_WEBSOCKET_SECURITY_FALLBACKS: dict[DependencyKey, Provider] = {
    SecurityContext: Provider(_websocket_security_context, key=SecurityContext, scope="request", sync_to_thread=False),
    Principal: Provider(_websocket_principal, key=Principal, scope="request", sync_to_thread=False),
    AuthorizationSnapshot: Provider(
        _websocket_authorization, key=AuthorizationSnapshot, scope="request", sync_to_thread=False
    ),
}


def _check_mount_cycles(app: "Vertebra", seen: frozenset[int]) -> None:
    """Validate every branch, including mounts that never contribute native routes."""
    ancestors = seen | {id(app)}
    for _, target, _ in app._mounts:
        if isinstance(target, core.Vertebra):
            if id(target) in ancestors:
                msg = "cyclic Vertebra mount detected"
                raise ValueError(msg)
            _check_mount_cycles(target, ancestors)


def _mount_is_isolated(owner: "Vertebra", mount_index: int, prefix: str) -> bool:
    """Check whether a mount can share the parent's native route table.

    Native routes discard converter names. Keep constrained prefixes in the mount
    matcher so an invalid parameter cannot select a child handler.
    """
    if "/:" in prefix or "/*" in prefix:
        return False
    if ":" in prefix and any(
        segment[1:-1].partition(":")[2].strip() not in {"", "str", "string"}
        for segment in _path_segments(prefix)
        if segment.startswith("{")
    ):
        return False
    if any(_route_reaches_mount(info.path, prefix) for info in owner._handler_index.values()):
        return False
    if any(_route_reaches_mount(route.path, prefix) for route in owner._websocket_routes):
        return False
    return not any(
        index != mount_index and _mount_prefixes_overlap(prefix, other)
        for index, (other, _, _) in enumerate(owner._mounts)
    )


def _mount_prefixes_overlap(first: str, second: str) -> bool:
    """Two prefixes overlap unless their common length contains incompatible literals."""
    return all(
        left == right or left.startswith("{") or right.startswith("{")
        for left, right in zip(_path_segments(first), _path_segments(second), strict=False)
    )


def _path_segments(path: str) -> tuple[str, ...]:
    return tuple(filter(None, path.split("/")))


def _route_reaches_mount(route_path: str, mount_prefix: str) -> bool:
    """Keep overlapping routes and shared parameter nodes out of the same native tree."""
    route = _path_segments(route_path)
    prefix = _path_segments(mount_prefix)
    shared_parameter = False
    for segment, mounted in zip(route, prefix, strict=False):
        if segment.startswith("{"):
            if segment[1:-1].partition(":")[2].strip() == "path":
                return True
            if mounted.startswith("{"):
                shared_parameter = True
        elif segment != mounted and not mounted.startswith("{"):
            return False
    return len(route) >= len(prefix) or shared_parameter


def add_route(app: "Vertebra", route: Route) -> None:
    """Append a single Route definition, bind its DI registry, index its handler, and notify plugins."""
    check_route_collisions(app, (route,))
    _add_route_unchecked(app, route)


def _add_routes_checked(app: "Vertebra", routes: Sequence[Route]) -> None:
    """Validate collisions once for ``routes``, then bind path converters and register each route."""
    check_route_collisions(app, routes)
    converters = app._router._path_converters
    for route in routes:
        _add_route_unchecked(app, bind_route_path_converters(route, converters=converters))


def _add_route_unchecked(app: "Vertebra", route: Route) -> None:
    """Register a single route after collision checking has already succeeded."""
    is_websocket = route.method == WEBSOCKET_METHOD
    if is_websocket and "request" not in app._dependency_scopes:
        msg = (
            f"WebSocket route {route.path!r} requires the 'request' dependency scope; "
            f"the app uses {app._dependency_scopes!r}"
        )
        raise ImproperConfigurationError(msg)
    if is_websocket and route.websocket is not None and is_servable_websocket_handler(route.handler):
        validate_websocket_options(route.websocket)
    route_layers = RouteLayers(
        exception_handlers=dict(route.exception_handlers),
        guards=route.guards,
        opt=dict(route.opt),
        parameters=route.parameters,
        type_encoders=dict(route.type_encoders),
    )
    has_app_layer = bool(
        app._dependencies or app._guards or app._exception_handlers or app._opt or app._parameters or app._type_encoders
    )
    effective_route = (
        route.with_context(
            dependencies=app._dependencies,
            guards=app._guards,
            exception_handlers=app._exception_handlers,
            opt=app._opt,
            parameters=app._parameters,
            type_encoders=app._type_encoders,
        )
        if has_app_layer
        else route
    )
    route_dependencies: Mapping[DependencyKey, Provider] = (
        {
            **websocket_security_fallbacks(
                app,
            ),
            **effective_route.dependencies,
        }
        if is_websocket
        else effective_route.dependencies
    )
    if not route_dependencies:
        route_registry = app._dependency_registry.freeze()
    else:
        route_registry = app._dependency_registry.merge(
            route_dependencies,
            name=f"{effective_route.method} {effective_route.path}",
        ).freeze()
        if "app" in app._dependency_scopes:
            plugins.check_app_divergence(app, route_registry, app._dependency_registry)
            for existing_registry in app._route_di_registries:
                plugins.check_app_divergence(app, route_registry, existing_registry)

    req_scope_index: int | None = None
    if "request" in app._dependency_scopes:
        active_req_seeds = tuple(
            key
            for key in (Request, Route, SecurityContext, Principal, AuthorizationSnapshot)
            if key in route_registry.providers and route_registry.providers[key].is_seed
        )
        req_scope_index = route_registry.validate_scope(
            "request",
            parent_scope="app" if app._dependency_context is not None else None,
            seed_keys=active_req_seeds,
        )

    handler_scope_index: int | None = None
    if "handler" in app._dependency_scopes:
        handler_parent: str | None = (
            "request"
            if "request" in app._dependency_scopes
            else ("app" if app._dependency_context is not None else None)
        )
        handler_scope_index = route_registry.validate_scope(
            "handler",
            parent_scope=handler_parent,
        )

    method_upper = effective_route.method.upper()
    if (
        not is_websocket
        and effective_route.path == "/"
        and method_upper in {"GET", "ANY"}
        and app._welcome_route_active
    ):
        welcome_id = make_handler_id("GET", "/")
        app._handler_index.pop(welcome_id, None)
        app._handlers.pop(welcome_id, None)
        app._route_layers.pop(welcome_id, None)
        app._welcome_route_active = False
    app._route_di_registries.append(route_registry)
    if is_websocket:
        app._websocket_routes.append(effective_route)
    else:
        app._routes.append(effective_route)
    if effective_route.name is not None:
        app._routes_by_name[effective_route.name] = effective_route
    handler_id = make_handler_id(effective_route.method, effective_route.path)
    if not is_websocket:
        app._handler_index[handler_id] = core.HandlerInfo(
            handler_id=handler_id,
            method=method_upper,
            path=effective_route.path,
            handler_name=getattr(effective_route.handler, "__qualname__", repr(effective_route.handler)),
            sync_to_thread=effective_route.sync_to_thread,
        )
    handler_fn = wrap_registered_handler(effective_route.handler)
    wrapped = cast("Any", handler_fn)
    wrapped.__vertebra_bound_route__ = effective_route
    wrapped.__vertebra_app_hooks__ = (
        app._after_exception,
        app._before_send,
        app._debug,
        dict(effective_route.type_encoders),
    )
    wrapped.__vertebra_di_registry__ = route_registry
    wrapped.__vertebra_app_di_context__ = app._dependency_context
    wrapped.__vertebra_request_scope_index__ = req_scope_index
    wrapped.__vertebra_handler_scope_index__ = handler_scope_index
    if not is_websocket and effective_route.cache is not False:
        cache_config = app._response_cache_config or ResponseCacheConfig()
        if cache_config.store not in app._stores:
            app._stores[cache_config.store] = MemoryStore()
        wrapped.__vertebra_response_cache__ = CompiledRouteCache(
            config=cache_config,
            store=app._stores[cache_config.store],
            expiration=effective_route.cache,
            key_builder=effective_route.cache_key_builder or cache_config.key_builder,
        )
    if is_websocket:
        app._websocket_handlers[handler_id] = handler_fn
    else:
        app._handlers[handler_id] = handler_fn
    app._route_layers[handler_id] = route_layers
    for plugin in app._plugins.receive_route:
        plugin.receive_route(effective_route)


def build_ingress_route_table(
    app: "Vertebra",
) -> "tuple[list[tuple[str, str, int]], list[tuple[str, int]], dict[int, core.FlattenedMountRoute]]":
    """Build flattened ingress routes, fallback mounts, and flattened route metadata."""
    _check_mount_cycles(app, frozenset())
    routes: list[tuple[str, str, int]] = [
        (info.method, info.path, handler_id) for handler_id, info in app._handler_index.items()
    ]
    used_ids: set[int] = {handler_id for _, _, handler_id in routes}
    next_id = 1
    mounts: list[tuple[str, int]] = []
    flattened: dict[int, core.FlattenedMountRoute] = {}

    def _allocate_flat_id() -> int:
        nonlocal next_id
        while next_id in used_ids:
            next_id += 1
        if next_id >= _RESERVED_HANDLER_ID_BASE:
            msg = "Flattened handler ID space exhausted below reserved handler ID range"
            raise ValueError(msg)
        flat_id = next_id
        used_ids.add(flat_id)
        next_id += 1
        return flat_id

    def _flatten_vertebra(
        child_app: "Vertebra",
        joined_prefix: str,
        ancestors: tuple[core.MountAncestor, ...],
    ) -> bool:
        needs_fallback = (
            404 in child_app._exception_handlers
            or NotFoundException in child_app._exception_handlers
            or bool(child_app._static_mounts)
            or bool(child_app._discovery_documents)
            or bool(child_app._websocket_routes)
        )

        for child_hid, info in child_app._handler_index.items():
            full_path = join_route_path(joined_prefix, info.path)
            flat_id = _allocate_flat_id()
            routes.append((info.method, full_path, flat_id))
            flattened[flat_id] = core.FlattenedMountRoute(
                handler_id=flat_id,
                method=info.method,
                full_path=full_path,
                ancestors=ancestors,
                child_handler_id=child_hid,
                child_handler=info,
                child_callable=child_app._handlers[child_hid],
            )

        for index, (prefix, target, _) in enumerate(child_app._mounts):
            if not isinstance(target, core.Vertebra) or not _mount_is_isolated(child_app, index, prefix):
                needs_fallback = True
                continue
            opts = child_app.mount_options_at(index)
            nested_prefix = join_mount_prefix(joined_prefix, prefix)
            nested_ancestors = (
                *ancestors,
                core.MountAncestor(
                    app=target,
                    relative_prefix=prefix,
                    inherit_state=opts.inherit_state,
                    inherit_before_send=opts.inherit_before_send,
                ),
            )
            if _flatten_vertebra(target, nested_prefix, nested_ancestors):
                needs_fallback = True

        return needs_fallback

    for index, (prefix, target, _) in enumerate(app._mounts):
        if isinstance(target, core.Vertebra) and _mount_is_isolated(app, index, prefix):
            opts = app.mount_options_at(index)
            ancestors = (
                core.MountAncestor(
                    app=target,
                    relative_prefix=prefix,
                    inherit_state=opts.inherit_state,
                    inherit_before_send=opts.inherit_before_send,
                ),
            )
            if not _flatten_vertebra(target, prefix, ancestors):
                continue
        mounts.append((prefix, index))

    return routes, mounts, flattened


def build_route(
    app: "Vertebra",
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
    methods = (http_method,) if isinstance(http_method, str) else tuple(http_method)
    if not methods:
        msg = "route() requires at least one HTTP method"
        raise ValueError(msg)
    if name is not None:
        if not name.strip():
            msg = "Route name must be a non-empty string when provided"
            raise ValueError(msg)
        if len(methods) > 1:
            msg = f"Route name {name!r} cannot be assigned to multiple HTTP methods {list(methods)!r}"
            raise RouteNameCollisionError(msg)
    validate_cache_expiration(cache)
    validate_cache_key_builder(cache_key_builder)
    normalized = normalize_path(path)
    coerced_params = coerce_layer_parameters(parameters)
    coerced_responses = coerce_responses(responses)
    merged_opt = merge_layer_auth_opt(opt, auth, layer="Vertebra.route")
    resolved_media_type: str | None = getattr(media_type, "value", media_type)

    def decorator(handler: Callable[..., Any]) -> Callable[..., Any]:
        segments = compile_path_template(normalized)
        routes = [
            Route(
                method=method.upper(),
                path=normalized,
                handler=handler,
                segments=segments,
                sync_to_thread=sync_to_thread,
                dependencies=coerce_dependencies(dependencies),
                guards=tuple(guards) if guards else (),
                middleware=tuple(middleware) if middleware else (),
                tags=tuple(tags),
                status_code=status_code,
                media_type=resolved_media_type,
                responses=dict(coerced_responses),
                exception_handlers=dict(exception_handlers) if exception_handlers else {},
                opt=dict(merged_opt),
                parameters=coerced_params,
                type_encoders=dict(type_encoders) if type_encoders else {},
                name=name,
                include_in_schema=include_in_schema,
                cache=cache,
                cache_key_builder=cache_key_builder,
            )
            for method in methods
        ]
        _add_routes_checked(app, routes)
        return handler

    return decorator


def build_websocket_route(
    app: "Vertebra",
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
    """Register an async WebSocket handler at ``path``."""
    build = websocket_route_builder(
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

    def decorator(handler: Callable[..., Awaitable[None]]) -> Callable[..., Awaitable[None]]:
        app.add_route(build(handler))
        return handler

    return decorator


def check_route_collisions(app: "Vertebra", routes: Sequence[Route]) -> None:
    """Reject routes that repeat a registered or sibling route name, HTTP method and path, or WebSocket path.

    Paths compare after normalization, so ``/items``, ``items``, and ``/items/`` are the same path
    unless a route keeps its trailing slash.

    Raises:
        RouteNameCollisionError: If a route name is already taken.
        ImproperConfigurationError: If an HTTP method and path, or a WebSocket path, is already taken.
    """
    seen_names: set[str] = set()
    seen_ids: set[int] = set()
    welcome_id = make_handler_id("GET", "/") if app._welcome_route_active else None
    for route in routes:
        if route.name is not None:
            if route.name in app._routes_by_name or route.name in seen_names:
                msg = f"Duplicate route name {route.name!r}"
                raise RouteNameCollisionError(msg)
            seen_names.add(route.name)
        route_id = make_handler_id(route.method, route.path)
        if route.method == WEBSOCKET_METHOD:
            if route_id in app._websocket_handlers or route_id in seen_ids:
                msg = f"Duplicate WebSocket route path {route.path!r}"
                raise ImproperConfigurationError(msg)
        elif (route_id in app._handlers and route_id != welcome_id) or route_id in seen_ids:
            msg = f"Handler already registered for path {route.path!r} and http method {route.method}"
            raise ImproperConfigurationError(msg)
        seen_ids.add(route_id)


def enable_docs(app: "Vertebra", config: Any = None) -> Any:
    """Enable OpenAPI schema and configured interactive documentation portals."""
    openapi_mod = import_module("vertebra.framework.openapi")
    cfg = config or openapi_mod.OpenAPIConfig()
    builder = openapi_mod.OpenAPISpecBuilder.from_app(app, config=cfg)
    app._openapi_config = cfg
    app._openapi_builder = builder

    @app.get(cfg.schema_path, include_in_schema=False)
    def _openapi_schema() -> dict[str, Any]:
        return cast("dict[str, Any]", builder.build())

    _openapi_schema.__name__ = "openapi_schema"
    _openapi_schema.__qualname__ = "Vertebra.openapi_schema"
    schema_id = make_handler_id("GET", cfg.schema_path)
    if schema_id in app._handler_index:
        prev = app._handler_index[schema_id]
        app._handler_index[schema_id] = core.HandlerInfo(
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

        app.get(docs_path, include_in_schema=False)(_make_docs_handler(docs_html, docs_path))

    return builder


def ensure_dev_welcome_route(app: "Vertebra", *, force_dev: bool = False) -> bool:
    """Register the development welcome route on unclaimed ``GET /`` when debug or ``VERTEBRA_DEV`` is active."""
    dev_env = os.environ.get("VERTEBRA_DEV", "").strip().lower() in {"1", "true", "yes", "on"}
    is_dev = bool(force_dev or app._debug or dev_env)
    has_user_get_root = any(route.path == "/" and route.method.upper() in {"GET", "ANY"} for route in app._routes)
    has_root_mount = any(prefix in {"", "/"} for prefix, _, _ in app._mounts)
    has_root_static_mount = any(mount.path_prefix == "/" for mount in app._static_mounts)
    has_frontend_root = (
        app._cross_origin_isolation.mode != "off"
        and app._cross_origin_isolation.frontend_prefix == "/"
        and bool(os.environ.get("VERTEBRA_VITE_PROXY") or os.environ.get("VERTEBRA_STATIC_DIR"))
    )
    welcome_id = make_handler_id("GET", "/")

    if not is_dev or has_user_get_root or has_root_mount or has_root_static_mount or has_frontend_root:
        if app._welcome_route_active:
            if not any(route.path == "/" and route.method.upper() == "GET" for route in app._routes):
                app._handler_index.pop(welcome_id, None)
                app._handlers.pop(welcome_id, None)
            app._welcome_route_active = False
        return False

    if app._welcome_route_active and welcome_id in app._handlers:
        return True

    welcome_mod = import_module("vertebra.framework._welcome")
    welcome_handler = welcome_mod.WelcomePageRenderer.make_handler(app)
    app._handler_index[welcome_id] = core.HandlerInfo(
        handler_id=welcome_id,
        method="GET",
        path="/",
        handler_name="WelcomePageRenderer.handle_welcome",
        sync_to_thread=False,
    )
    app._handlers[welcome_id] = welcome_handler
    app._welcome_route_active = True
    return True


def mount_subapp(
    app: "Vertebra",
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
    """Mount a Vertebra, WSGI, ASGI, or RSGI sub-application under a path prefix."""
    norm_prefix = normalize_mount_prefix(prefix)
    norm_protocol = protocol.strip().lower()
    valid_protocols = ("auto", "asgi", "wsgi", "rsgi", "rsgi-sync")
    if norm_protocol not in valid_protocols:
        allowed = ", ".join(sorted(valid_protocols))
        msg = f"Invalid mount protocol {protocol!r} for prefix {norm_prefix or '/'!r}; expected one of: {allowed}"
        raise ValueError(msg)
    if norm_prefix:
        for existing_prefix, _existing_app, _existing_proto in app._mounts:
            if normalize_mount_prefix(existing_prefix) == norm_prefix:
                msg = f"Duplicate mount prefix {norm_prefix!r} is already registered on this application"
                raise ValueError(msg)
    resolved_sub_app = sub_app
    if isinstance(sub_app, str):
        mounts_mod = import_module("vertebra.server.mounts.spec")
        validated = mounts_mod.validate_mount_target_spec(sub_app, prefix=norm_prefix or "/")
        resolved_sub_app = validated if lazy else mounts_mod.resolve_mount_target(validated, prefix=norm_prefix or "/")
    if norm_prefix in {"", "/"} and app._welcome_route_active:
        welcome_id = make_handler_id("GET", "/")
        app._handler_index.pop(welcome_id, None)
        app._handlers.pop(welcome_id, None)
        app._route_layers.pop(welcome_id, None)
        app._welcome_route_active = False
    while len(app._mount_options) < len(app._mounts):
        app._mount_options.append(core.MountOptions())
    app._mounts.append((norm_prefix, resolved_sub_app, norm_protocol))
    app._mount_options.append(
        core.MountOptions(
            include_in_schema=bool(include_in_schema),
            inherit_state=bool(inherit_state),
            inherit_before_send=bool(inherit_before_send),
            inherit_websocket_middleware=bool(inherit_websocket_middleware),
            websocket_middleware=tuple(websocket_middleware),
            tags=tuple(tags),
        )
    )


_SSE_RESPONSE_HEADERS: list[tuple[bytes, bytes]] = [
    (b"content-type", b"text/event-stream; charset=utf-8"),
    (b"cache-control", b"no-cache"),
    (b"x-accel-buffering", b"no"),
]


def _extract_last_event_id(request: Request) -> str:
    header_val = request.headers.get("last-event-id")
    if header_val:
        return str(header_val)
    query = request.query
    if query:
        for key, value in parse_qsl(query, keep_blank_values=False):
            if key == "lastEventId" and value:
                return value
    return ""


def _encode_sse_item(item: Any, seq: int) -> bytes:
    if isinstance(item, bytes):
        if item.endswith(b"\n\n"):
            return item
        return b"id: %b\ndata: %b\n\n" % (str(seq).encode("ascii"), item.replace(b"\n", b"\ndata: "))
    encode_method = getattr(item, "encode", None)
    if callable(encode_method) and hasattr(item, "event") and hasattr(item, "data"):
        return cast("bytes", encode_method())
    payload = encode_json_bytes(item)
    return b"id: %b\ndata: %b\n\n" % (str(seq).encode("ascii"), payload)


def _format_subscription_stream(
    source: AsyncIterable[Any] | Iterable[Any],
    *,
    broker: Any = None,
    topic: str | None = None,
) -> AsyncIterator[bytes]:
    async def _stream() -> AsyncIterator[bytes]:
        seq = 0
        sse_mod = ensure_module("vertebra.agent.core.sse") if broker is not None else None
        if isinstance(source, AsyncIterable):
            async for item in source:
                seq += 1
                encoded = _encode_sse_item(item, seq)
                if broker is not None and topic is not None and sse_mod is not None:
                    frame = (
                        item
                        if isinstance(item, sse_mod.SseFrame)
                        else sse_mod.SseFrame(
                            id=str(seq),
                            event="message",
                            data=item if isinstance(item, bytes) else encode_json_bytes(item),
                        )
                    )
                    broker.publish(topic, frame)
                yield encoded
        else:
            for item in source:
                seq += 1
                encoded = _encode_sse_item(item, seq)
                if broker is not None and topic is not None and sse_mod is not None:
                    frame = (
                        item
                        if isinstance(item, sse_mod.SseFrame)
                        else sse_mod.SseFrame(
                            id=str(seq),
                            event="message",
                            data=item if isinstance(item, bytes) else encode_json_bytes(item),
                        )
                    )
                    broker.publish(topic, frame)
                yield encoded

    return _stream()


def register_procedure_and_mount(app: "Vertebra", proc: Any, *, prefix: str) -> None:
    """Register a Procedure in the app's ProcedureRouter and mount its HTTP, SSE, and gRPC endpoints."""
    proc_router = app._ensure_procedure_router()
    bound = proc_router.register(proc)
    norm_prefix = normalize_prefix(prefix) or "/_rpc"
    rpc_path = f"{norm_prefix}/{bound.name}"
    grpc_path = f"/vertebra.rpc.ProcedureService/{bound.name}"
    proc_name = bound.name

    if bound.kind == "subscription":

        async def _rpc_subscription_handler(request: Request) -> Any:
            result = await proc_router.call(
                proc_name,
                None,
                request=request,
                di_registry=app._dependency_registry,
                app_di_context=app._dependency_context,
            )
            if isinstance(result, TopicSubscription):
                return (200, list(_SSE_RESPONSE_HEADERS), result)
            broker = bound.broker
            topic_spec = bound.topic
            if isinstance(topic_spec, str):
                resolved_topic = topic_spec
            elif callable(topic_spec):
                resolved_topic = str(topic_spec(request))
            else:
                resolved_topic = proc_name
            if broker is not None and result is None:
                last_event_id = _extract_last_event_id(request)
                replay = "cursor" if last_event_id else "retained"
                attach_async = getattr(broker, "attach_async", None)
                body = (
                    await cast("Awaitable[Any]", attach_async(resolved_topic, replay=replay, cursor=last_event_id))
                    if callable(attach_async)
                    else broker.attach(resolved_topic, replay=replay, cursor=last_event_id)
                )
                return (200, list(_SSE_RESPONSE_HEADERS), body)
            if isinstance(result, AsyncIterable) or (
                isinstance(result, Iterable) and not isinstance(result, (bytes, bytearray, memoryview, str, Mapping))
            ):
                stream = _format_subscription_stream(result, broker=broker, topic=resolved_topic)
                return (200, list(_SSE_RESPONSE_HEADERS), stream)
            req_ct = request.headers.get("content-type")
            if req_ct and req_ct.startswith("application/grpc"):
                frame_mv = encode_grpc_frame_into(result, format=req_ct)
                return Response.from_buffer(
                    200,
                    frame_mv,
                    [("content-type", req_ct), ("grpc-status", "0")],
                    request.request_id,
                )
            return (200, list(_SSE_RESPONSE_HEADERS), _format_subscription_stream((result,)))

        _rpc_subscription_handler.__name__ = f"rpc_sub_{proc_name}"
        _rpc_subscription_handler.__qualname__ = f"Vertebra.rpc_sub_{proc_name}"
        app.add_route(Route(method="GET", path=rpc_path, handler=_rpc_subscription_handler, tags=("rpc", "sse")))
        app.add_route(Route(method="POST", path=rpc_path, handler=_rpc_subscription_handler, tags=("rpc", "sse")))
        app.add_route(Route(method="POST", path=grpc_path, handler=_rpc_subscription_handler, tags=("rpc", "grpc")))
        return

    async def _rpc_http_handler(request: Request) -> Any:
        result = await proc_router.call(
            proc_name,
            None,
            request=request,
            di_registry=app._dependency_registry,
            app_di_context=app._dependency_context,
        )
        req_ct = request.headers.get("content-type")
        if req_ct and req_ct.startswith("application/grpc"):
            frame_mv = encode_grpc_frame_into(result, format=req_ct)
            return Response.from_buffer(
                200,
                frame_mv,
                [("content-type", req_ct), ("grpc-status", "0")],
                request.request_id,
            )
        return result

    _rpc_http_handler.__name__ = f"rpc_{proc_name}"
    _rpc_http_handler.__qualname__ = f"Vertebra.rpc_{proc_name}"
    app.add_route(Route(method="POST", path=rpc_path, handler=_rpc_http_handler, tags=("rpc",)))
    app.add_route(Route(method="POST", path=grpc_path, handler=_rpc_http_handler, tags=("rpc", "grpc")))
    if bound.kind == "query":
        app.add_route(Route(method="GET", path=rpc_path, handler=_rpc_http_handler, tags=("rpc",)))


def register_target(app: "Vertebra", target: Any) -> Any:
    """Register a Router, Controller, ProcedureRouter, Procedure, Route, plugin, or decorated callable."""
    if isinstance(target, Route):
        app.add_route(target)
        return target

    if isinstance(target, Router):
        check_route_collisions(app, target.routes)
        app._routers.append(target)
        converters = app._router._path_converters
        for route in target.routes:
            _add_route_unchecked(app, bind_route_path_converters(route, converters=converters))
        for proc in target.procedures:
            register_procedure_and_mount(app, proc, prefix=app._ensure_procedure_router().prefix)
        return target

    procs_mod = sys.modules.get("vertebra.framework.routing.procedures")
    if procs_mod is not None and isinstance(target, procs_mod.ProcedureRouter):
        for proc in target.procedures.values():
            register_procedure_and_mount(app, proc, prefix=target.prefix)
        return target

    if procs_mod is not None and isinstance(target, procs_mod.Procedure):
        register_procedure_and_mount(app, target, prefix=app._ensure_procedure_router().prefix)
        return target

    if isinstance(target, Controller):
        ctrl_cls = type(target)
        ctrl_routes = ctrl_cls.get_routes(target)
        check_route_collisions(app, ctrl_routes)
        app._controllers.append(target)
        converters = app._router._path_converters
        for route in ctrl_routes:
            _add_route_unchecked(app, bind_route_path_converters(route, converters=converters))
        for proc in ctrl_cls.get_procedures(target):
            register_procedure_and_mount(app, proc, prefix=app._ensure_procedure_router().prefix)
        return target

    if isinstance(target, type) and issubclass(target, Controller):
        ctrl_type: type[Controller] = target
        ctrl_routes = ctrl_type.get_routes(None)
        check_route_collisions(app, ctrl_routes)
        app._controllers.append(target)
        converters = app._router._path_converters
        for route in ctrl_routes:
            _add_route_unchecked(app, bind_route_path_converters(route, converters=converters))
        for proc in ctrl_type.get_procedures(None):
            register_procedure_and_mount(app, proc, prefix=app._ensure_procedure_router().prefix)
        return target

    if callable(target):
        routes = getattr(target, "__vertebra_routes__", None)
        if routes:
            _add_routes_checked(app, routes)
            return target

    provide_session = getattr(target, "provide_session", None)
    provide_connection = getattr(target, "provide_connection", None)
    if provide_session is not None or provide_connection is not None:
        app._databases.append(target)
        bind_key = getattr(target, "bind_key", None)
        session_key = f"{bind_key}_session" if bind_key and bind_key != "default" else "db_session"
        conn_key = f"{bind_key}_connection" if bind_key and bind_key != "default" else "db_connection"
        added_db_deps: dict[DependencyKey, Provider | Callable[..., Any]] = {}
        if session_key not in app._dependencies and provide_session is not None:
            added_db_deps[session_key] = provide_session
        if conn_key not in app._dependencies and provide_connection is not None:
            added_db_deps[conn_key] = provide_connection
        if added_db_deps:
            app.extend_dependencies(added_db_deps)
        return target

    if plugins.is_plugin(target):
        plugins.register_plugin(app, target)
        return target

    msg = "register expects a Router, Controller, ProcedureRouter, Procedure, Route, plugin, or decorated handler"
    raise TypeError(msg)


def websocket_security_fallbacks(app: "Vertebra") -> dict[DependencyKey, Provider]:
    """Return connect-token-aware security providers for keys the app registry only seeds."""
    app_providers = app._dependency_registry.providers
    return {
        key: provider
        for key, provider in _WEBSOCKET_SECURITY_FALLBACKS.items()
        if key in app_providers and app_providers[key].is_seed
    }


def wrap_registered_handler(handler_fn: Callable[..., Any]) -> Callable[..., Any]:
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
