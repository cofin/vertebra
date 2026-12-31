"""Handler dispatch specification compilation, invoker builders, and protocol wrappers."""

import asyncio
import contextvars
import functools
import inspect
import logging
import types
from collections.abc import AsyncIterable, Callable, Iterator, Mapping, Sequence
from datetime import timedelta
from typing import Annotated, Any, AnyStr, Final, Literal, Union, cast, get_args, get_origin, get_type_hints

import msgspec

from vertebra._vertebra import GrpcResponseStream, Request, Response, TopicSubscription
from vertebra.cache.backends import ttl_seconds
from vertebra.di import (
    DependencyKey,
    DIContext,
    DIRegistry,
    Provider,
)
from vertebra.di.core import inspect_callable_bindings
from vertebra.framework.app import State
from vertebra.framework.exceptions import HTTPException
from vertebra.framework.middleware.pipeline import compile_middleware_chain
from vertebra.framework.params import (
    ParamDeclaration,
    RequestParams,
    apply_layer_parameters,
    compile_request_params,
)
from vertebra.framework.routing.response_cache import (
    CACHE_FOREVER,
    CachedResponseEnvelope,
    CacheExpiration,
    CompiledRouteCache,
    ResponseCacheConfig,
    decode_cached_response,
    encode_cached_response,
)
from vertebra.framework.routing.router import WEBSOCKET_METHOD, ParamSpec, Route, compile_path_extractor
from vertebra.framework.security.guards import GuardPlan, compile_guard_plans
from vertebra.framework.stores import BaseKeyValueStore, MemoryStore
from vertebra.server.dispatch.arguments import (
    ParamExtractor,
    ParamPlan,
    SeedBuilder,
    assemble_async_args,
    assemble_sync_args,
    assemble_sync_fast_args,
    bind_guard_param_readers,
    bind_param_extractor,
    bind_request_seed_builder,
    build_default_route_registry,
    build_no_di_flat_invoker,
    can_solve_subgraph_sync_fast,
    compile_handler_param_plans,
    name_invoker,
    resolve_sync_fast_di_arg,
)
from vertebra.server.dispatch.exceptions import (
    ExceptionDispatchContext,
    handle_exception_async,
)
from vertebra.server.dispatch.guards import (
    build_async_scoped_guarded,
    build_sync_fast_guarded,
    build_sync_scoped_guarded,
    enforce_guards_async,
    enforce_guards_sync,
)
from vertebra.server.responses import PendingStream, ResponseContentType, get_worker_executor
from vertebra.server.responses.background import apply_background_overrides
from vertebra.server.responses.coercion import (
    DEFAULT_EXCEPTION_CONTEXT,
    build_route_exception_context,
    coerce_middleware_response,
    direct_submit_status,
    materialize_response,
)
from vertebra.server.responses.media import (
    DEFAULT_CONTENT_TYPE,
    JSON_MEDIA_TYPE,
    RAW_BUFFER_TYPES,
    TEXT_MEDIA_TYPE,
    TypeEncoders,
    apply_content_type,
    build_response_content_type,
    is_background_response,
    is_streaming_storage_response,
    media_type_content_type,
    to_str_header_pairs,
)
from vertebra.server.responses.streaming import extract_streaming_response, is_async_storage_response
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.type_guards import unwrap_type_alias

__all__ = (
    "EXCLUDED_STATE_KEYS",
    "HandlerSpec",
    "build_request_from_scope",
    "clone_request_for_path",
    "compile_handler_spec",
    "compile_handler_table",
    "copy_request_state",
)

EXCLUDED_STATE_KEYS: Final[frozenset[str]] = frozenset({"_vertebra_mount_matched", "root_path"})


def copy_request_state(
    source: Mapping[str, Any] | None,
    target: dict[str, Any],
    *,
    excluded: frozenset[str] = EXCLUDED_STATE_KEYS,
) -> None:
    """Copy request state entries into ``target``, omitting keys listed in ``excluded``."""
    if not source:
        return
    target.update({key: value for key, value in source.items() if key not in excluded})


def clone_request_for_path(
    request: Request,
    path: str,
    *,
    handler_id: int,
    app: Any = None,
    path_params: dict[str, Any] | None = None,
    inherit_state: bool = True,
    root_path: str = "",
) -> Request:
    """Build a child ``Request`` carrying ``path`` and inherited headers, client, and state."""
    raw_query = request.raw_query
    target = f"{path}?{raw_query.decode('latin-1')}" if raw_query else path
    child = Request.from_parts(
        request.method,
        target,
        body=request.body,
        request_id=request.request_id,
        handler_id=handler_id,
        headers=request.headers.asgi_items(),
        tls=request.scheme == "https",
        path_params=path_params,
        app=app,
        client=request.client,
        http_version=request.http_version,
    )
    if inherit_state:
        copy_request_state(request.state, child.state)
    if root_path:
        child.state["root_path"] = root_path
    return child


def build_request_from_scope(
    scope: Mapping[str, Any],
    path: str,
    *,
    handler_id: int = 0,
    path_params: dict[str, Any] | None = None,
    app: Any = None,
    excluded_state_keys: frozenset[str] = EXCLUDED_STATE_KEYS,
) -> Request:
    """Build a handshake ``Request`` from an ASGI scope and copy allowed scope state."""
    query = bytes(scope.get("query_string") or b"").decode("latin-1")
    client = scope.get("client")
    request = Request.from_parts(
        "GET",
        f"{path}?{query}" if query else path,
        headers=[(bytes(name), bytes(value)) for name, value in scope.get("headers") or ()],
        handler_id=handler_id,
        tls=scope.get("scheme") == "wss",
        path_params=path_params,
        app=app,
        client=(str(client[0]), int(client[1])) if client else None,
    )
    scope_state = scope.get("state")
    if isinstance(scope_state, Mapping) and scope_state:
        copy_request_state(scope_state, request.state, excluded=excluded_state_keys)
    return request


class HandlerSpec(msgspec.Struct, frozen=True):
    """Pre-compiled dispatch specification and invoker for a route handler."""

    has_params: bool
    """Whether the route handler declares one or more parameters."""
    is_async: bool
    """Whether execution requires awaiting a coroutine (async handler, async DI, or async guard)."""
    param_names: tuple[str, ...]
    """Ordered tuple of parameter names declared on the handler signature."""
    invoker: Callable[..., Any]
    """Pre-compiled single-argument callable `invoker(request)` executing guards, DI, and the handler."""
    sync_to_thread: bool = False
    """When True, offload synchronous handler execution onto the worker thread pool."""
    status_code: int = 200
    """Default HTTP response status code configured on the route."""
    exception_context: ExceptionDispatchContext | None = None
    """Optional route-scoped exception handling, hook, and debug context."""
    error_method: str | None = None
    """Static uppercase HTTP verb cached for lazy async error metadata."""
    error_path: str | None = None
    """Static literal route path cached for lazy async error metadata."""
    content_type: ResponseContentType = DEFAULT_CONTENT_TYPE
    """Route ``content-type`` headers and body encoder for plain handler results."""


def compile_handler_spec(
    handler: Callable[..., Any],
    *,
    sync_to_thread: bool | None = None,
    route: Route | None = None,
    di_registry: DIRegistry | None = None,
    app_di_context: DIContext | None = None,
    exception_context: ExceptionDispatchContext | None = None,
    raise_server_exceptions: bool = False,
) -> HandlerSpec:
    """Compile one-shot request parameters, DI v3 plans, guards, middleware, and invocation strategy for a handler."""
    bound_app_ctx: DIContext | None = app_di_context or getattr(handler, "__vertebra_app_di_context__", None)
    resolved = _resolve_handler_context(
        handler,
        route=route,
        di_registry=di_registry,
        app_di_context=app_di_context,
    )
    bound_route = resolved.bound_route
    route_cache = _resolve_route_cache(handler, bound_route)
    inertia_plugin: Any = None
    if bound_app_ctx is not None:
        app_state = bound_app_ctx.seeds.get(State)
        inertia_plugin = app_state.get("inertia_plugin") if isinstance(app_state, Mapping) else None

    if route_cache is not None and resolved.guards:
        plan = _plan_handler_compilation(resolved, sync_to_thread=sync_to_thread)
        merged_ctx = _merge_exception_context(exception_context, plan.route_exception_context)
        content_type = (
            _resolve_route_content_type(bound_route)
            if (bound_route is not None and bound_route.method != WEBSOCKET_METHOD)
            else DEFAULT_CONTENT_TYPE
        )
        spec = _compile_guarded_cached_spec(
            plan,
            route_cache,
            content_type=content_type,
            exception_context=merged_ctx,
            inertia_plugin=inertia_plugin,
            handler=handler,
        )
    else:
        spec = _compile_handler_spec_core(
            handler,
            sync_to_thread=sync_to_thread,
            route=route,
            di_registry=di_registry,
            app_di_context=app_di_context,
            resolved=resolved,
        )
        if inertia_plugin is not None:
            spec = _wrap_inertia_handler_spec(spec, inertia_plugin, handler)
        if exception_context is not None:
            spec = msgspec.structs.replace(
                spec,
                exception_context=_merge_exception_context(exception_context, spec.exception_context),
            )
        if bound_route is not None and bound_route.method != WEBSOCKET_METHOD:
            spec = _attach_route_content_type(spec, bound_route)
        if route_cache is not None:
            spec = _wrap_response_cache_spec(spec, route_cache)

    if bound_route is not None and bound_route.method and bound_route.method != "ANY" and "{" not in bound_route.path:
        spec = msgspec.structs.replace(
            spec,
            error_method=bound_route.method,
            error_path=bound_route.path,
        )
    if bound_route is not None and bound_route.middleware:
        spec = _wrap_route_middleware_spec(
            spec,
            bound_route.middleware,
            raise_server_exceptions=raise_server_exceptions,
        )
    return spec


def compile_handler_table(
    handlers: Mapping[int, Callable[..., Any] | HandlerSpec],
    *,
    exception_context: ExceptionDispatchContext | None = None,
    raise_server_exceptions: bool = False,
) -> dict[int, HandlerSpec]:
    """Pre-compile dispatch specs for all registered handler callables, optionally pre-merging exception context."""
    compiled: dict[int, HandlerSpec] = {}
    for hid, fn in handlers.items():
        if isinstance(fn, HandlerSpec):
            if exception_context is None:
                compiled[hid] = fn
            else:
                merged_ctx = (
                    exception_context
                    if fn.exception_context is None
                    else exception_context.merge_route(fn.exception_context)
                )
                compiled[hid] = msgspec.structs.replace(fn, exception_context=merged_ctx)
        else:
            compiled[hid] = compile_handler_spec(
                fn,
                exception_context=exception_context,
                raise_server_exceptions=raise_server_exceptions,
            )
    return compiled


class _ResolvedHandlerContext(msgspec.Struct, frozen=True):
    """Compile-time route, DI registry, and scope metadata resolved in step 1 of spec compilation."""

    handler: Callable[..., Any]
    bound_route: Route | None
    route_registry: DIRegistry | None
    bound_app_ctx: DIContext | None
    req_scope_index: int | None
    handler_scope_index: int | None
    default_sync_to_thread: bool
    guards: tuple[Callable[..., Any], ...]
    segments: tuple[str | ParamSpec, ...]
    status_code: int
    path_param_names: frozenset[str]
    handler_name: str
    route_exception_context: ExceptionDispatchContext | None


class CompiledHandlerPlan(msgspec.Struct, frozen=True):
    """Compile-time parameter, guard, and DI scope plan produced in step 2 of spec compilation."""

    handler: Callable[..., Any]
    params: tuple[str, ...]
    has_params: bool
    handler_is_async: bool
    effective_is_async: bool
    resolved_sync_to_thread: bool
    status_code: int
    route_exception_context: ExceptionDispatchContext | None
    compiled_plans: tuple[ParamPlan, ...]
    guard_plans: tuple[GuardPlan, ...]
    route_registry: DIRegistry | None
    bound_app_ctx: DIContext | None
    req_scope_index: int | None
    handler_scope_index: int | None
    has_di_params: bool
    has_di_context_param: bool
    has_async_di: bool
    has_gen_di: bool
    can_use_sync_fast: bool
    capture_response_status: bool
    seed_request: bool
    bound_route: Route | None
    seed_route: bool
    has_req_scope: bool
    has_handler_scope: bool
    guards_need_req_scope: bool
    compiled_params: RequestParams | None
    guard_compiled_params: RequestParams | None
    deferred_compiled_params: RequestParams | None
    path_extractor: Callable[[Any], dict[str, Any]] | None
    guard_path_extractor: Callable[[Any], dict[str, Any]] | None
    deferred_path_extractor: Callable[[Any], dict[str, Any]] | None


def _resolve_handler_context(
    handler: Callable[..., Any],
    *,
    route: Route | None = None,
    di_registry: DIRegistry | None = None,
    app_di_context: DIContext | None = None,
) -> _ResolvedHandlerContext:
    """Resolve bound route metadata, frozen DI registry, and request/handler scope indices."""
    registered_route: Route | None = getattr(handler, "__vertebra_bound_route__", None)
    bound_route = resolve_bound_route(handler, route)

    attached_registry: DIRegistry | None = getattr(handler, "__vertebra_di_registry__", None)
    attached_app_hooks: tuple[Any, Any, Any, Any] | None = getattr(handler, "__vertebra_app_hooks__", None)
    bound_app_ctx: DIContext | None = app_di_context or getattr(handler, "__vertebra_app_di_context__", None)
    attached_req_scope_index: int | None = getattr(handler, "__vertebra_request_scope_index__", None)
    attached_handler_scope_index: int | None = getattr(handler, "__vertebra_handler_scope_index__", None)

    route_registry: DIRegistry | None
    if di_registry is not None:
        route_registry = (
            di_registry.merge(bound_route.dependencies).freeze()
            if (bound_route is not None and bound_route.dependencies)
            else (di_registry if di_registry.is_frozen else di_registry.freeze())
        )
    elif attached_registry is not None:
        route_registry = attached_registry if attached_registry.is_frozen else attached_registry.freeze()
    elif bound_app_ctx is not None:
        base_reg = bound_app_ctx.registry
        route_registry = (
            base_reg.merge(bound_route.dependencies).freeze()
            if (bound_route is not None and bound_route.dependencies)
            else base_reg
        )
    elif bound_route is not None and bound_route.dependencies:
        route_registry = build_default_route_registry(bound_route.dependencies)
    else:
        route_registry = None

    if registered_route is not None:
        handler = registered_route.handler
        default_sync_to_thread = (route or registered_route).sync_to_thread
    else:
        default_sync_to_thread = bool(getattr(handler, "__vertebra_sync_to_thread__", False))

    guards: tuple[Callable[..., Any], ...] = bound_route.guards if bound_route is not None else ()
    segments: tuple[str | ParamSpec, ...] = bound_route.segments if bound_route is not None else ()
    status_code: int = bound_route.status_code if bound_route is not None else 200
    path_param_names = frozenset(seg.name for seg in segments if isinstance(seg, ParamSpec))
    handler_name = getattr(handler, "__qualname__", repr(handler))

    req_scope_index: int | None = None
    handler_scope_index: int | None = None
    if route_registry is not None:
        if "request" in route_registry.scopes:
            if di_registry is None and attached_registry is route_registry and attached_req_scope_index is not None:
                req_scope_index = attached_req_scope_index
            else:
                req_scope_index = route_registry.validate_scope(
                    "request",
                    parent_scope=bound_app_ctx.scope if bound_app_ctx is not None else None,
                )
        if "handler" in route_registry.scopes:
            if di_registry is None and attached_registry is route_registry and attached_handler_scope_index is not None:
                handler_scope_index = attached_handler_scope_index
            else:
                handler_parent = (
                    "request"
                    if "request" in route_registry.scopes
                    else (bound_app_ctx.scope if bound_app_ctx is not None else None)
                )
                handler_scope_index = route_registry.validate_scope("handler", parent_scope=handler_parent)

    return _ResolvedHandlerContext(
        handler=handler,
        bound_route=bound_route,
        route_registry=route_registry,
        bound_app_ctx=bound_app_ctx,
        req_scope_index=req_scope_index,
        handler_scope_index=handler_scope_index,
        default_sync_to_thread=default_sync_to_thread,
        guards=guards,
        segments=segments,
        status_code=status_code,
        path_param_names=path_param_names,
        handler_name=handler_name,
        route_exception_context=build_route_exception_context(bound_route, attached_app_hooks),
    )


def _iter_session_teardown_checkers(app_state: Mapping[str, Any]) -> list[Callable[..., Any]]:
    """Collect callable ``route_requires_session_teardown`` hooks registered in ``app_state``.

    Uses ``inspect.getattr_static`` when scanning arbitrary ``app_state`` values so lazy
    proxies and mock objects with dynamic ``__getattr__`` are not triggered.
    """
    checkers: list[Callable[..., Any]] = []
    seen: set[int] = set()
    for value in app_state.values():
        if value is None or inspect.getattr_static(value, "route_requires_session_teardown", None) is None:
            continue
        requires = getattr(value, "route_requires_session_teardown", None)
        if callable(requires):
            obj_id = id(value)
            if obj_id not in seen:
                seen.add(obj_id)
                checkers.append(requires)
    registered = app_state.get("session_teardown_plugins")
    if isinstance(registered, Sequence) and not isinstance(registered, (str, bytes, bytearray)):
        for plugin in registered:
            if plugin is None or inspect.getattr_static(plugin, "route_requires_session_teardown", None) is None:
                continue
            requires = getattr(plugin, "route_requires_session_teardown", None)
            if callable(requires):
                obj_id = id(plugin)
                if obj_id not in seen:
                    seen.add(obj_id)
                    checkers.append(requires)
    return checkers


def _route_captures_response_status(
    app_ctx: DIContext | None,
    registry: DIRegistry | None,
    direct_keys: Sequence[DependencyKey],
    *,
    has_di_context: bool,
) -> bool:
    """Ask registered session-teardown plugins at startup whether this route needs a response status.

    Queries every plugin in ``app_state`` exposing ``route_requires_session_teardown`` (including
    ``sqlspec_plugin``, ``alchemy_plugin``, and any plugin registered in ``session_teardown_plugins``).
    A provider accepting ``DIContext`` can resolve a session dynamically even when its dependency
    graph contains no explicit session key.
    """
    if app_ctx is None:
        return False
    app_state = app_ctx.seeds.get(State)
    if not isinstance(app_state, Mapping):
        return False
    checkers = _iter_session_teardown_checkers(app_state)
    if not checkers:
        return False
    if registry is not None and not has_di_context:
        has_di_context = any(registry.get_plan(key).is_subgraph_context_aware for key in direct_keys)
    return any(bool(requires(registry, direct_keys, has_di_context=has_di_context)) for requires in checkers)


def _plan_handler_compilation(
    ctx: _ResolvedHandlerContext,
    *,
    sync_to_thread: bool | None = None,
) -> CompiledHandlerPlan:
    """Compile parameter plans, guard plans, RequestParams extractors, and DI scope flags."""
    route_registry = ctx.route_registry
    bound_app_ctx = ctx.bound_app_ctx
    req_scope_index = ctx.req_scope_index
    handler_scope_index = ctx.handler_scope_index

    bindings = (
        route_registry.resolve_callable_bindings(ctx.handler)
        if route_registry is not None
        else inspect_callable_bindings(ctx.handler)
    )
    params = tuple(b.name for b in bindings)
    has_params = bool(params)
    handler_is_async = inspect.iscoroutinefunction(ctx.handler)
    guard_plans, guard_param_decls, guard_di_keys = compile_guard_plans(
        ctx.guards,
        bound_route=ctx.bound_route,
        route_registry=route_registry,
        path_param_names=ctx.path_param_names,
    )
    has_async_guards = any(gp.is_async for gp in guard_plans)
    guards_need_di_context = any(arg.kind == "di_context" for gp in guard_plans for arg in gp.args)

    (
        param_plans,
        handler_param_decls,
        handler_di_keys,
        has_di_params,
        has_di_context_param,
        has_async_di,
        has_gen_di,
    ) = compile_handler_param_plans(
        bindings,
        handler_name=ctx.handler_name,
        route_registry=route_registry,
        path_param_names=ctx.path_param_names,
        bound_route=ctx.bound_route,
    )

    if route_registry is None and (has_di_context_param or guards_need_di_context):
        route_registry = build_default_route_registry()
        if "request" in route_registry.scopes:
            req_scope_index = route_registry.validate_scope(
                "request",
                parent_scope=bound_app_ctx.scope if bound_app_ctx is not None else None,
            )
        if "handler" in route_registry.scopes:
            handler_parent = (
                "request"
                if "request" in route_registry.scopes
                else (bound_app_ctx.scope if bound_app_ctx is not None else None)
            )
            handler_scope_index = route_registry.validate_scope("handler", parent_scope=handler_parent)

    app_scope_index = bound_app_ctx.scope_index if bound_app_ctx is not None else None
    app_provider_keys = bound_app_ctx.registry.providers if bound_app_ctx is not None else None
    has_guard_async_di = False
    has_guard_gen_di = False
    guard_has_non_app_di = False
    if route_registry is not None:
        for key in guard_di_keys:
            plan = route_registry.get_plan(key)
            is_app_only = _is_app_scoped_guard_key(
                plan.scope_index,
                plan.provider,
                key,
                app_scope_index=app_scope_index,
                app_provider_keys=app_provider_keys,
            )
            has_guard_async_di = has_guard_async_di or plan.is_subgraph_async or plan.requires_thread
            if not is_app_only:
                guard_has_non_app_di = True
                has_guard_gen_di = has_guard_gen_di or plan.is_subgraph_generator or plan.is_subgraph_context_aware
    elif guard_di_keys:
        guard_has_non_app_di = True

    all_di_keys: list[DependencyKey] = [*handler_di_keys, *guard_di_keys]
    provider_param_decls: tuple[ParamDeclaration, ...] = (
        route_registry.collect_request_param_declarations(all_di_keys)
        if (route_registry is not None and all_di_keys)
        else ()
    )
    all_consumer_decls: list[ParamDeclaration] = [*handler_param_decls, *guard_param_decls, *provider_param_decls]
    layer_parameters = ctx.bound_route.parameters if ctx.bound_route is not None else None
    all_param_decls: tuple[ParamDeclaration, ...] = (
        apply_layer_parameters(all_consumer_decls, layer_parameters) if layer_parameters else tuple(all_consumer_decls)
    )
    compiled_params: RequestParams | None = compile_request_params(all_param_decls) if all_param_decls else None
    needs_path_params = compiled_params is not None and compiled_params.needs_path

    guard_compiled_params: RequestParams | None = None
    deferred_compiled_params: RequestParams | None = None
    if ctx.guards and compiled_params is not None:
        guard_provider_decls: tuple[ParamDeclaration, ...] = (
            route_registry.collect_request_param_declarations(guard_di_keys)
            if (route_registry is not None and guard_di_keys)
            else ()
        )
        requested_guard_keys = {decl.param_key for decl in (*guard_param_decls, *guard_provider_decls)}
        if requested_guard_keys:
            guard_decls = tuple(
                decl for decl in compiled_params.canonical_declarations if decl.param_key in requested_guard_keys
            )
            deferred_decls = tuple(
                decl for decl in compiled_params.canonical_declarations if decl.param_key not in requested_guard_keys
            )
            guard_compiled_params = compile_request_params(guard_decls) if guard_decls else None
            deferred_compiled_params = compile_request_params(deferred_decls) if deferred_decls else None
        else:
            deferred_compiled_params = compiled_params

    effective_is_async = handler_is_async or has_async_di or has_async_guards or has_guard_async_di
    resolved_sync_to_thread = (ctx.default_sync_to_thread if sync_to_thread is None else sync_to_thread) and (
        not effective_is_async
    )
    compiled_plans = tuple(param_plans)
    path_extractor = compile_path_extractor(ctx.segments) if needs_path_params else None
    guard_path_extractor = (
        path_extractor if (guard_compiled_params is not None and guard_compiled_params.needs_path) else None
    )
    deferred_path_extractor = (
        path_extractor if (deferred_compiled_params is not None and deferred_compiled_params.needs_path) else None
    )
    seed_request = (
        route_registry is not None and Request in route_registry.providers and route_registry.providers[Request].is_seed
    )
    seed_route = (
        ctx.bound_route is not None
        and route_registry is not None
        and Route in route_registry.providers
        and route_registry.providers[Route].is_seed
    )
    guards_need_req_scope = (
        guards_need_di_context
        or guard_has_non_app_di
        or any(
            gp.is_security_guard
            or gp.is_authorization_predicate
            or any(
                arg.kind in ("security_context", "principal", "authorization_snapshot", "di_context") for arg in gp.args
            )
            for gp in guard_plans
        )
    )
    can_use_sync_fast = (
        not has_async_di
        and not has_gen_di
        and not has_guard_async_di
        and not has_guard_gen_di
        and not guards_need_req_scope
        and not has_di_context_param
        and (
            route_registry is None
            or all(
                can_solve_subgraph_sync_fast(
                    route_registry,
                    key,
                    req_scope_index=req_scope_index,
                    handler_scope_index=handler_scope_index,
                    app_scope_index=app_scope_index,
                    app_providers=app_provider_keys,
                )
                for key in handler_di_keys
            )
        )
    )
    has_handler_scope = (
        route_registry is not None
        and handler_scope_index is not None
        and (
            has_di_context_param
            or any(plan.kind == "di" and plan.scope_index == handler_scope_index for plan in compiled_plans)
        )
    )
    has_req_scope = (
        route_registry is not None
        and req_scope_index is not None
        and (has_di_context_param or guards_need_req_scope or has_di_params or has_handler_scope)
    )

    return CompiledHandlerPlan(
        handler=ctx.handler,
        params=params,
        has_params=has_params,
        handler_is_async=handler_is_async,
        effective_is_async=effective_is_async,
        resolved_sync_to_thread=resolved_sync_to_thread,
        status_code=ctx.status_code,
        route_exception_context=ctx.route_exception_context,
        compiled_plans=compiled_plans,
        guard_plans=guard_plans,
        route_registry=route_registry,
        bound_app_ctx=bound_app_ctx,
        req_scope_index=req_scope_index,
        handler_scope_index=handler_scope_index,
        has_di_params=has_di_params,
        has_di_context_param=has_di_context_param,
        has_async_di=has_async_di,
        has_gen_di=has_gen_di,
        can_use_sync_fast=can_use_sync_fast,
        capture_response_status=_route_captures_response_status(
            bound_app_ctx, route_registry, all_di_keys, has_di_context=has_di_context_param or guards_need_di_context
        ),
        seed_request=seed_request,
        bound_route=ctx.bound_route,
        seed_route=seed_route,
        has_req_scope=has_req_scope,
        has_handler_scope=has_handler_scope,
        guards_need_req_scope=guards_need_req_scope,
        compiled_params=compiled_params,
        guard_compiled_params=guard_compiled_params,
        deferred_compiled_params=deferred_compiled_params,
        path_extractor=path_extractor,
        guard_path_extractor=guard_path_extractor,
        deferred_path_extractor=deferred_path_extractor,
    )


def _is_app_scoped_guard_key(
    scope_index: int,
    provider: Provider,
    key: DependencyKey,
    *,
    app_scope_index: int | None,
    app_provider_keys: Mapping[DependencyKey, Provider] | None,
) -> bool:
    """Return True when a guard DI key resolves directly from the root app DIContext without a request scope."""
    return (
        app_scope_index is not None
        and app_provider_keys is not None
        and scope_index == app_scope_index
        and app_provider_keys.get(key) is provider
    )


def _build_sync_fast_unguarded(plan: CompiledHandlerPlan) -> Callable[[Any], Any]:
    """Build an unguarded pure-sync fast-path invoker with compile-time bound extractors."""
    registry = plan.route_registry
    if not plan.has_di_params or registry is None:
        return build_no_di_flat_invoker(plan, "_invoke_sync_fast")

    handler = plan.handler
    compiled_plans = plan.compiled_plans
    app_ctx = plan.bound_app_ctx
    extract_validated = bind_param_extractor(plan.compiled_params, plan.path_extractor)
    req_idx = plan.req_scope_index
    handler_idx = plan.handler_scope_index
    build_seeds = bind_request_seed_builder(plan.seed_request, plan.bound_route, plan.seed_route)

    if len(compiled_plans) == 1:
        single_plan = compiled_plans[0]
        if single_plan.kind == "di" and single_plan.di_key is not None:
            di_key = single_plan.di_key
            app_scope_index = app_ctx.scope_index if app_ctx is not None else None
            if not single_plan.is_seed and app_ctx is not None and single_plan.scope_index == app_scope_index:

                def _invoke_fast_single_app_di(
                    _request: Request,
                    _h: Any = handler,
                    _app_ctx: DIContext = app_ctx,
                    _key: DependencyKey = di_key,
                ) -> Any:
                    return _h(_app_ctx.solve_sync(_key))

                return name_invoker(_invoke_fast_single_app_di, "_invoke_sync_fast")

            def _invoke_fast_single_di(
                request: Request,
                _h: Any = handler,
                _plan: ParamPlan = single_plan,
                _key: DependencyKey = di_key,
                _extract: ParamExtractor = extract_validated,
                _reg: DIRegistry = registry,
                _app_ctx: DIContext | None = app_ctx,
                _app_idx: int | None = app_scope_index,
                _req_idx: int | None = req_idx,
                _h_idx: int | None = handler_idx,
                _build_seeds: SeedBuilder = build_seeds,
            ) -> Any:
                return _h(
                    resolve_sync_fast_di_arg(
                        _plan,
                        _key,
                        _extract(request),
                        _reg,
                        _app_ctx,
                        _app_idx,
                        _build_seeds(request),
                        _req_idx,
                        _h_idx,
                        None,
                        None,
                    )
                )

            return name_invoker(_invoke_fast_single_di, "_invoke_sync_fast")

    def _invoke_fast_di(
        request: Request,
        _h: Any = handler,
        _plans: tuple[ParamPlan, ...] = compiled_plans,
        _extract: ParamExtractor = extract_validated,
        _reg: DIRegistry = registry,
        _app_ctx: DIContext | None = app_ctx,
        _req_idx: int | None = req_idx,
        _h_idx: int | None = handler_idx,
        _build_seeds: SeedBuilder = build_seeds,
    ) -> Any:
        call_args = assemble_sync_fast_args(
            _plans, request, _extract(request), _reg, _app_ctx, _build_seeds(request), _req_idx, _h_idx
        )
        return _h(*call_args)

    return name_invoker(_invoke_fast_di, "_invoke_sync_fast")


def _build_sync_fast_invoker(plan: CompiledHandlerPlan) -> Callable[[Any], Any]:
    """Dispatch pure-sync fast-path invoker construction by guard presence."""
    if plan.guard_plans:
        return build_sync_fast_guarded(plan)
    return _build_sync_fast_unguarded(plan)


def _build_sync_scoped_unguarded(plan: CompiledHandlerPlan) -> Callable[[Any], Any]:
    """Build a specialized unguarded scoped sync invoker by (has_req_scope, has_handler_scope)."""
    handler = plan.handler
    capture = plan.capture_response_status
    default_status = plan.status_code
    compiled_plans = plan.compiled_plans
    app_ctx = plan.bound_app_ctx
    registry = plan.route_registry
    req_idx = plan.req_scope_index
    handler_idx = plan.handler_scope_index
    build_seeds = bind_request_seed_builder(plan.seed_request, plan.bound_route, plan.seed_route)
    extract = bind_param_extractor(plan.compiled_params, plan.path_extractor)

    if plan.has_req_scope and registry is not None and req_idx is not None:
        if plan.has_handler_scope and handler_idx is not None:

            def _invoke_req_handler(
                request: Request,
                _h: Any = handler,
                _capture: bool = capture,
                _status: int = default_status,
                _plans: tuple[ParamPlan, ...] = compiled_plans,
                _extract: ParamExtractor = extract,
                _reg: DIRegistry = registry,
                _app_ctx: DIContext | None = app_ctx,
                _req_idx: int = req_idx,
                _h_idx: int = handler_idx,
                _build_seeds: SeedBuilder = build_seeds,
            ) -> Any:
                validated = _extract(request)
                with (
                    DIContext._create_fast(
                        _reg,
                        "request",
                        _req_idx,
                        parent=_app_ctx,
                        seeds=_build_seeds(request),
                        request_params=validated,
                    ) as req_ctx,
                    DIContext._create_fast(_reg, "handler", _h_idx, parent=req_ctx) as handler_ctx,
                ):
                    result = _h(*assemble_sync_args(_plans, request, validated, handler_ctx))
                    if _capture:
                        req_ctx.response_status = direct_submit_status(result, _status)
                    return result

            return name_invoker(_invoke_req_handler, "_invoke_sync_scoped")

        def _invoke_req_only(
            request: Request,
            _h: Any = handler,
            _capture: bool = capture,
            _status: int = default_status,
            _plans: tuple[ParamPlan, ...] = compiled_plans,
            _extract: ParamExtractor = extract,
            _reg: DIRegistry = registry,
            _app_ctx: DIContext | None = app_ctx,
            _req_idx: int = req_idx,
            _build_seeds: SeedBuilder = build_seeds,
        ) -> Any:
            validated = _extract(request)
            with DIContext._create_fast(
                _reg,
                "request",
                _req_idx,
                parent=_app_ctx,
                seeds=_build_seeds(request),
                request_params=validated,
            ) as req_ctx:
                result = _h(*assemble_sync_args(_plans, request, validated, req_ctx))
                if _capture:
                    req_ctx.response_status = direct_submit_status(result, _status)
                return result

        return name_invoker(_invoke_req_only, "_invoke_sync_scoped")

    if plan.has_handler_scope and registry is not None and handler_idx is not None:

        def _invoke_handler_only(
            request: Request,
            _h: Any = handler,
            _plans: tuple[ParamPlan, ...] = compiled_plans,
            _extract: ParamExtractor = extract,
            _reg: DIRegistry = registry,
            _app_ctx: DIContext | None = app_ctx,
            _h_idx: int = handler_idx,
        ) -> Any:
            validated = _extract(request)
            with DIContext._create_fast(
                _reg, "handler", _h_idx, parent=_app_ctx, request_params=validated
            ) as handler_ctx:
                return _h(*assemble_sync_args(_plans, request, validated, handler_ctx))

        return name_invoker(_invoke_handler_only, "_invoke_sync_scoped")

    def _invoke_unscoped(
        request: Request,
        _h: Any = handler,
        _plans: tuple[ParamPlan, ...] = compiled_plans,
        _extract: ParamExtractor = extract,
        _app_ctx: DIContext | None = app_ctx,
    ) -> Any:
        return _h(*assemble_sync_args(_plans, request, _extract(request), _app_ctx))

    return name_invoker(_invoke_unscoped, "_invoke_sync_scoped")


def _build_sync_scoped_invoker(plan: CompiledHandlerPlan) -> Callable[[Any], Any]:
    """Dispatch scoped synchronous invoker construction by (has_guards, has_req_scope, has_handler_scope)."""
    if plan.guard_plans:
        return build_sync_scoped_guarded(plan)
    return _build_sync_scoped_unguarded(plan)


def _build_async_scoped_unguarded(plan: CompiledHandlerPlan) -> Callable[[Any], Any]:
    """Build a specialized unguarded async invoker by (has_req_scope, has_handler_scope)."""
    handler = plan.handler
    capture = plan.capture_response_status
    default_status = plan.status_code
    handler_is_async = plan.handler_is_async
    compiled_plans = plan.compiled_plans
    app_ctx = plan.bound_app_ctx
    registry = plan.route_registry
    req_idx = plan.req_scope_index
    handler_idx = plan.handler_scope_index
    build_seeds = bind_request_seed_builder(plan.seed_request, plan.bound_route, plan.seed_route)
    extract = bind_param_extractor(plan.compiled_params, plan.path_extractor)

    if plan.has_req_scope and registry is not None and req_idx is not None:
        if plan.has_handler_scope and handler_idx is not None:

            async def _invoke_req_handler(
                request: Request,
                _h: Any = handler,
                _capture: bool = capture,
                _status: int = default_status,
                _h_is_async: bool = handler_is_async,
                _plans: tuple[ParamPlan, ...] = compiled_plans,
                _extract: ParamExtractor = extract,
                _reg: DIRegistry = registry,
                _app_ctx: DIContext | None = app_ctx,
                _req_idx: int = req_idx,
                _h_idx: int = handler_idx,
                _build_seeds: SeedBuilder = build_seeds,
            ) -> Any:
                validated = _extract(request)
                async with (
                    DIContext._create_fast(
                        _reg,
                        "request",
                        _req_idx,
                        parent=_app_ctx,
                        seeds=_build_seeds(request),
                        request_params=validated,
                    ) as req_ctx,
                    DIContext._create_fast(_reg, "handler", _h_idx, parent=req_ctx) as handler_ctx,
                ):
                    result = _h(*(await assemble_async_args(_plans, request, validated, handler_ctx)))
                    if _h_is_async or is_middleware_awaitable(result):
                        result = await result
                    if _capture:
                        req_ctx.response_status = direct_submit_status(result, _status)
                    return result

            return name_invoker(_invoke_req_handler, "_invoke_compiled_async")

        async def _invoke_req_only(
            request: Request,
            _h: Any = handler,
            _capture: bool = capture,
            _status: int = default_status,
            _h_is_async: bool = handler_is_async,
            _plans: tuple[ParamPlan, ...] = compiled_plans,
            _extract: ParamExtractor = extract,
            _reg: DIRegistry = registry,
            _app_ctx: DIContext | None = app_ctx,
            _req_idx: int = req_idx,
            _build_seeds: SeedBuilder = build_seeds,
        ) -> Any:
            validated = _extract(request)
            async with DIContext._create_fast(
                _reg,
                "request",
                _req_idx,
                parent=_app_ctx,
                seeds=_build_seeds(request),
                request_params=validated,
            ) as req_ctx:
                result = _h(*(await assemble_async_args(_plans, request, validated, req_ctx)))
                if _h_is_async or is_middleware_awaitable(result):
                    result = await result
                if _capture:
                    req_ctx.response_status = direct_submit_status(result, _status)
                return result

        return name_invoker(_invoke_req_only, "_invoke_compiled_async")

    if plan.has_handler_scope and registry is not None and handler_idx is not None:

        async def _invoke_handler_only(
            request: Request,
            _h: Any = handler,
            _h_is_async: bool = handler_is_async,
            _plans: tuple[ParamPlan, ...] = compiled_plans,
            _extract: ParamExtractor = extract,
            _reg: DIRegistry = registry,
            _app_ctx: DIContext | None = app_ctx,
            _h_idx: int = handler_idx,
        ) -> Any:
            validated = _extract(request)
            async with DIContext._create_fast(
                _reg, "handler", _h_idx, parent=_app_ctx, request_params=validated
            ) as handler_ctx:
                result = _h(*(await assemble_async_args(_plans, request, validated, handler_ctx)))
                return await result if _h_is_async or is_middleware_awaitable(result) else result

        return name_invoker(_invoke_handler_only, "_invoke_compiled_async")

    use_async_assemble = plan.has_di_params and app_ctx is not None

    async def _invoke_unscoped(
        request: Request,
        _h: Any = handler,
        _h_is_async: bool = handler_is_async,
        _plans: tuple[ParamPlan, ...] = compiled_plans,
        _extract: ParamExtractor = extract,
        _app_ctx: DIContext | None = app_ctx,
        _use_async_di: bool = use_async_assemble,
    ) -> Any:
        validated = _extract(request)
        call_args = (
            await assemble_async_args(_plans, request, validated, _app_ctx)
            if _use_async_di
            else assemble_sync_args(_plans, request, validated, _app_ctx)
        )
        result = _h(*call_args)
        return await result if _h_is_async or is_middleware_awaitable(result) else result

    return name_invoker(_invoke_unscoped, "_invoke_compiled_async")


def _build_compiled_async_invoker(plan: CompiledHandlerPlan) -> Callable[[Any], Any]:
    """Dispatch compiled async invoker construction by (has_guards, has_req_scope, has_handler_scope)."""
    if plan.guard_plans:
        return build_async_scoped_guarded(plan)
    return _build_async_scoped_unguarded(plan)


def _compile_handler_spec_core(
    handler: Callable[..., Any],
    *,
    sync_to_thread: bool | None = None,
    route: Route | None = None,
    di_registry: DIRegistry | None = None,
    app_di_context: DIContext | None = None,
    resolved: _ResolvedHandlerContext | None = None,
) -> HandlerSpec:
    """Compile the core parameter, DI, and guard execution spec prior to optional protocol wrappers."""
    resolved_ctx = (
        resolved
        if resolved is not None
        else _resolve_handler_context(
            handler,
            route=route,
            di_registry=di_registry,
            app_di_context=app_di_context,
        )
    )
    plan = _plan_handler_compilation(resolved_ctx, sync_to_thread=sync_to_thread)

    if not plan.has_params and not plan.guard_plans and plan.compiled_params is None:

        def _invoke_no_args(_request: Any, _h: Any = plan.handler) -> Any:
            return _h()

        return HandlerSpec(
            has_params=False,
            is_async=plan.effective_is_async,
            param_names=(),
            invoker=_invoke_no_args,
            sync_to_thread=plan.resolved_sync_to_thread,
            status_code=plan.status_code,
            exception_context=plan.route_exception_context,
        )

    if (
        len(plan.compiled_plans) == 1
        and plan.compiled_plans[0].kind == "request"
        and not plan.guard_plans
        and plan.compiled_params is None
    ):
        return HandlerSpec(
            has_params=True,
            is_async=plan.effective_is_async,
            param_names=plan.params,
            invoker=plan.handler,
            sync_to_thread=plan.resolved_sync_to_thread,
            status_code=plan.status_code,
            exception_context=plan.route_exception_context,
        )

    if plan.handler_is_async and not plan.has_di_params and not plan.has_di_context_param and not plan.guard_plans:
        invoker = build_no_di_flat_invoker(plan, "_invoke_async_no_di_flat")
        is_async = True
        use_sync_to_thread = False
    elif not plan.effective_is_async and plan.can_use_sync_fast:
        invoker = _build_sync_fast_invoker(plan)
        is_async = False
        use_sync_to_thread = plan.resolved_sync_to_thread
    elif not plan.effective_is_async:
        invoker = _build_sync_scoped_invoker(plan)
        is_async = False
        use_sync_to_thread = plan.resolved_sync_to_thread
    else:
        invoker = _build_compiled_async_invoker(plan)
        is_async = True
        use_sync_to_thread = False

    return HandlerSpec(
        has_params=plan.has_params,
        is_async=is_async,
        param_names=plan.params,
        invoker=invoker,
        sync_to_thread=use_sync_to_thread,
        status_code=plan.status_code,
        exception_context=plan.route_exception_context,
    )


def _wrap_inertia_handler_spec(spec: HandlerSpec, inertia_plugin: Any, handler: Callable[..., Any]) -> HandlerSpec:
    """Wrap a compiled HandlerSpec so InertiaResponse returns negotiate through InertiaPlugin middleware.

    A handler whose return annotation rules out the plugin response type keeps its original spec. Under an
    asynchronous SSR client a synchronous handler keeps its thread placement: a ``sync_to_thread`` handler
    runs on the worker executor, any other handler runs inline, and only the SSR render is awaited on the loop.
    """
    response_cls: type = inertia_plugin.response_type
    registered_route: Route | None = getattr(handler, "__vertebra_bound_route__", None)
    if not _may_return_type(registered_route.handler if registered_route is not None else handler, response_cls):
        return spec

    base_invoker = spec.invoker
    async_mw = inertia_plugin.async_middleware
    sync_mw = inertia_plugin.sync_middleware

    if spec.is_async or inertia_plugin.has_async_ssr:
        base_is_async = spec.is_async
        base_in_thread = spec.sync_to_thread

        async def _invoke_inertia_async(request: Any) -> Any:
            if base_is_async:
                raw = await base_invoker(request)
            elif base_in_thread:
                raw = await asyncio.get_running_loop().run_in_executor(
                    get_worker_executor(),
                    functools.partial(contextvars.copy_context().run, base_invoker, request),
                )
            else:
                raw = base_invoker(request)
            if inspect.isawaitable(raw):
                raw = await raw
            if isinstance(raw, response_cls):
                return await async_mw.process(request, raw)
            return raw

        return msgspec.structs.replace(
            spec,
            is_async=True,
            sync_to_thread=False,
            invoker=_invoke_inertia_async,
        )

    def _invoke_inertia_sync(request: Any) -> Any:
        raw = base_invoker(request)
        if isinstance(raw, response_cls):
            return sync_mw.process(request, raw)
        return raw

    return msgspec.structs.replace(spec, invoker=_invoke_inertia_sync)


def _may_return_type(handler: Callable[..., Any], target_cls: type) -> bool:
    """Return False only when the handler return annotation rules out an instance of ``target_cls``.

    A missing, ``Any``, or unresolvable annotation counts as able to return it.
    """
    try:
        annotation = get_type_hints(handler, include_extras=True).get("return", Any)
        return _annotation_admits_type(annotation, target_cls)
    except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
        return True


def _annotation_admits_type(annotation: Any, target_cls: type) -> bool:
    """Return True when a resolved annotation, union member, or ``Annotated`` base can hold ``target_cls``."""
    annotation = unwrap_type_alias(annotation)
    if annotation is Any:
        return True
    origin = get_origin(annotation)
    if origin is None:
        if isinstance(annotation, type):
            return issubclass(annotation, target_cls) or issubclass(target_cls, annotation)
        return True
    if origin is Annotated:
        return _annotation_admits_type(get_args(annotation)[0], target_cls)
    if origin is Union or origin is types.UnionType:
        return any(_annotation_admits_type(member, target_cls) for member in get_args(annotation))
    if origin is Literal:
        return any(isinstance(arg, target_cls) for arg in get_args(annotation))
    if isinstance(origin, type):
        return issubclass(target_cls, origin)
    return True


def _merge_exception_context(
    exception_context: ExceptionDispatchContext | None,
    route_exception_context: ExceptionDispatchContext | None,
) -> ExceptionDispatchContext | None:
    """Merge app-level and route-level exception contexts when both are present."""
    if exception_context is None:
        return route_exception_context
    if route_exception_context is None:
        return exception_context
    return exception_context.merge_route(route_exception_context)


def _resolve_route_content_type(route: Route) -> ResponseContentType:
    """Resolve the route's content types and body encoder from ``media_type`` or the return annotation."""
    if route.media_type is not None:
        return media_type_content_type(route.media_type)
    try:
        annotation: Any = get_type_hints(route.handler, include_extras=True).get("return", inspect.Signature.empty)
    except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
        return DEFAULT_CONTENT_TYPE
    annotation = unwrap_type_alias(annotation)
    if annotation is inspect.Signature.empty or _annotation_is_subclass(annotation, Response):
        return DEFAULT_CONTENT_TYPE
    if annotation is AnyStr or _annotation_is_subclass(annotation, (str, bytes)):
        return media_type_content_type(TEXT_MEDIA_TYPE)
    return build_response_content_type(JSON_MEDIA_TYPE)


def _attach_route_content_type(spec: HandlerSpec, route: Route) -> HandlerSpec:
    """Attach the route's content types and body encoder, decided once from ``media_type`` or the return annotation.

    An explicit ``media_type`` wins; otherwise a ``str``, ``bytes``, ``AnyStr``, or all-``str``/``bytes``
    ``Literal`` annotation (after unwrapping ``Annotated`` and PEP 695 ``TypeAliasType``) selects
    ``text/plain``, and any other annotation except a ``Response`` selects ``application/json``.
    An unannotated handler keeps sending no ``content-type`` for byte results. Both sync and async
    dispatchers apply ``spec.content_type`` directly without wrapping ``spec.invoker``.
    """
    content_type = _resolve_route_content_type(route)
    if content_type is DEFAULT_CONTENT_TYPE:
        return spec
    return msgspec.structs.replace(spec, content_type=content_type)


def _annotation_is_subclass(annotation: Any, target: type | tuple[type, ...]) -> bool:
    """Return True when an annotation, its ``Annotated`` base, alias target, literal values, or union members match ``target``."""
    annotation = unwrap_type_alias(annotation)
    origin = get_origin(annotation)
    if origin is Annotated:
        return _annotation_is_subclass(get_args(annotation)[0], target)
    if origin is Union or origin is types.UnionType:
        return all(_annotation_is_subclass(member, target) for member in get_args(annotation))
    if origin is Literal:
        args = get_args(annotation)
        return bool(args) and all(isinstance(arg, target) for arg in args)
    candidate = origin if origin is not None else annotation
    return isinstance(candidate, type) and issubclass(candidate, target)


def resolve_bound_route(handler: Callable[..., Any], route: Route | None) -> Route | None:
    """Return the bound ``Route`` attached to ``handler``, preferring an explicit ``route`` argument."""
    registered_route: Route | None = getattr(handler, "__vertebra_bound_route__", None)
    bound_route = route or registered_route
    if bound_route is None:
        attached_routes: Sequence[Route] = getattr(handler, "__vertebra_routes__", ())
        if len(attached_routes) == 1:
            bound_route = attached_routes[0]
    return bound_route


def is_server_exception(exc: Exception) -> bool:
    collapsed: BaseException = exc
    while isinstance(collapsed, BaseExceptionGroup) and len(collapsed.exceptions) == 1:
        collapsed = collapsed.exceptions[0]
    return not isinstance(collapsed, (HTTPException, msgspec.ValidationError))


_COROUTINE_TYPE: Final[type[Any]] = types.CoroutineType
_NON_AWAITABLE_TYPES = (dict, list, bytes, str, int, float, bool, type(None), Response)


def is_middleware_awaitable(raw: Any) -> bool:
    """Preserve awaitable subclasses and metaclasses with custom equality."""
    cls = type(raw)
    if cls is _COROUTINE_TYPE:
        return True
    return (type(cls) is not type or cls not in _NON_AWAITABLE_TYPES) and inspect.isawaitable(raw)


def needs_storage_resolution(raw: Any) -> bool:
    """Only unloaded asynchronous storage requires a coroutine before middleware."""
    return is_async_storage_response(raw.content if is_background_response(raw) else raw)


async def resolve_async_storage_for_middleware(
    raw: Any,
    request_id: int,
    *,
    background_tasks: list[Any] | None = None,
) -> Any:
    """Resolve an async StreamingStorageResponse (or BackgroundResponse wrapping one) into a Response."""
    if is_background_response(raw):
        if not is_async_storage_response(raw.content):
            return raw
        if background_tasks is not None:
            background_tasks.extend(raw.iter_tasks())
        sp_status, sp_headers, sp_body = await raw.content.to_async_fastpath_tuple()
        sp_str_headers = to_str_header_pairs(list(sp_headers)) if sp_headers else None
        inner = (
            Response.from_buffer(sp_status, sp_body, sp_str_headers, request_id)
            if isinstance(sp_body, memoryview)
            else Response(status=sp_status, body=sp_body, headers=sp_str_headers, request_id=request_id)
        )
        return apply_background_overrides(
            inner,
            status_code=raw.status_code,
            headers=raw.headers,
            request_id=request_id,
        )
    if is_async_storage_response(raw):
        sp_status, sp_headers, sp_body = await raw.to_async_fastpath_tuple()
        sp_str_headers = to_str_header_pairs(list(sp_headers)) if sp_headers else None
        if isinstance(sp_body, memoryview):
            return Response.from_buffer(sp_status, sp_body, sp_str_headers, request_id)
        return Response(status=sp_status, body=sp_body, headers=sp_str_headers, request_id=request_id)
    return raw


def _wrap_route_middleware_spec(
    spec: HandlerSpec,
    middlewares: tuple[Any, ...],
    *,
    raise_server_exceptions: bool = False,
) -> HandlerSpec:
    """Wrap a compiled HandlerSpec invoker with route, controller, and router middleware."""
    base_invoker = spec.invoker
    base_is_async = spec.is_async
    base_in_thread = spec.sync_to_thread
    status_code = spec.status_code
    effective_ctx = spec.exception_context if spec.exception_context is not None else DEFAULT_EXCEPTION_CONTEXT
    type_encoders = effective_ctx.type_encoders
    content_type = spec.content_type

    async def _route_endpoint(request: Request) -> Response:
        pending = PendingStream.current()
        collected = pending.background_tasks if pending is not None else None
        checkpoint = pending.checkpoint() if pending is not None else 0
        try:
            if base_is_async:
                raw = await base_invoker(request)
            elif base_in_thread:
                raw = await asyncio.get_running_loop().run_in_executor(
                    get_worker_executor(),
                    functools.partial(contextvars.copy_context().run, base_invoker, request),
                )
            else:
                raw = base_invoker(request)
            if is_middleware_awaitable(raw):
                raw = await raw
            raw = apply_content_type(raw, request.request_id, status_code, content_type, type_encoders)
        except Exception as exc:
            if pending is not None:
                await pending.abandon(since=checkpoint, status_code=500)
            if raise_server_exceptions and is_server_exception(exc):
                raise
            return cast(
                "Response",
                await handle_exception_async(
                    exc,
                    request,
                    effective_ctx,
                    coerce_response=functools.partial(
                        coerce_middleware_response,
                        type_encoders=type_encoders,
                        background_tasks=collected,
                    ),
                    run_before_send=False,
                ),
            )
        if needs_storage_resolution(raw):
            raw = await resolve_async_storage_for_middleware(raw, request.request_id, background_tasks=collected)
        if pending is not None:
            sentinel = pending.register_special(raw, request.request_id, status_code=status_code)
            if sentinel is not None:
                return sentinel
        return coerce_middleware_response(
            raw,
            request.request_id,
            status_code=status_code,
            type_encoders=type_encoders,
            background_tasks=collected,
        )

    compiled_chain = compile_middleware_chain(middlewares, _route_endpoint)

    async def _invoke_route_middleware(request: Request) -> Any:
        pending = PendingStream()
        with pending.activate():
            try:
                response: Any = await compiled_chain(request)
                response = pending.unwrap_background(response, request.request_id)
                response = await pending.claim(response)
                if is_background_response(response):
                    response = coerce_middleware_response(
                        response,
                        request.request_id,
                        status_code=status_code,
                        type_encoders=type_encoders,
                        background_tasks=pending.background_tasks,
                    )
                    response = PendingStream.strip_marker(response)
            except BaseException:
                await pending.abandon(status_code=500)
                raise
        if pending.has_background_tasks:
            bg_cls = ensure_module("vertebra.framework.queues.background").BackgroundResponse
            return bg_cls(content=response, background=tuple(pending.background_tasks))
        return response

    return msgspec.structs.replace(
        spec,
        is_async=True,
        sync_to_thread=False,
        invoker=_invoke_route_middleware,
    )


_CACHEABLE_FAST_TYPES: Final[tuple[type[Any], ...]] = (dict, list, str, bytes, int, float, bool)

_UNCACHEABLE_RESPONSE_TYPE_NAMES: Final[frozenset[str]] = frozenset(
    {
        "ASGIFileResponse",
        "ASGIStreamingResponse",
        "ASGIStreamingSSEResponse",
        "EventStream",
        "FileResponse",
        "PathSendResponse",
        "SseResponse",
        "StreamingResponse",
        "StreamingStorageResponse",
        "ZeroCopySendResponse",
    }
)


def _resolve_route_cache(handler: Callable[..., Any], bound_route: Route | None) -> CompiledRouteCache | None:
    """Resolve compiled route cache configuration from the handler or bound route."""
    if bound_route is not None and bound_route.method == WEBSOCKET_METHOD:
        return None
    attached = getattr(handler, "__vertebra_response_cache__", None)
    if isinstance(attached, CompiledRouteCache):
        return attached
    if bound_route is not None and bound_route.cache is not False:
        config = ResponseCacheConfig()
        return CompiledRouteCache(
            config=config,
            store=MemoryStore(),
            expiration=bound_route.cache,
            key_builder=bound_route.cache_key_builder or config.key_builder,
        )
    return None


def _resolve_sync_memory_store(store: Any) -> tuple[Any, Any] | None:
    """Return ``(backend, state)`` when ``store`` supports direct synchronous ``MemoryStore`` access."""
    if not isinstance(store, MemoryStore) or store.driver is not None:
        return None
    store_type = type(store)
    if (
        store_type.get is not BaseKeyValueStore.get
        or store_type.set is not BaseKeyValueStore.set
        or store_type.delete is not BaseKeyValueStore.delete
    ):
        return None
    instance_dict = getattr(store, "__dict__", None)
    if instance_dict and ("get" in instance_dict or "set" in instance_dict or "delete" in instance_dict):
        return None
    cache = getattr(store, "_cache", None)
    backend = getattr(cache, "_backend", None)
    state = getattr(cache, "_state", None)
    if backend is None or state is None or not hasattr(backend, "_get_sync"):
        return None
    return backend, state


def _is_uncacheable_result(raw: Any, status_code: int) -> bool:
    """Return True when ``raw`` is a stream, file, background, or offload return that must bypass caching."""
    if raw is None or type(raw) in _CACHEABLE_FAST_TYPES or type(raw) is Response:
        return False
    if inspect.isgenerator(raw) or inspect.isasyncgen(raw) or isinstance(raw, AsyncIterable):
        return True
    if isinstance(raw, Iterator) and not isinstance(raw, (*RAW_BUFFER_TYPES, str, Mapping, Sequence)):
        return True
    if isinstance(raw, (GrpcResponseStream, TopicSubscription)) or is_streaming_storage_response(raw):
        return True
    if isinstance(raw, tuple) and len(raw) == 3 and isinstance(raw[2], TopicSubscription):
        return True
    if is_background_response(raw):
        return True
    if any(cls.__name__ in _UNCACHEABLE_RESPONSE_TYPE_NAMES for cls in type(raw).__mro__):
        return True
    return extract_streaming_response(raw, default_status=status_code) is not None


def _has_set_cookie_header(headers: Sequence[tuple[bytes, bytes]]) -> bool:
    """Return True when any response header is ``set-cookie`` (case-insensitive)."""
    return any(name.lower() == b"set-cookie" for name, _ in headers)


def _resolve_cache_ttl(
    expiration: CacheExpiration,
    default_expiration: int,
    request: Request,
) -> int | timedelta | Literal[False] | None:
    """Resolve effective TTL in seconds/timedelta, ``None`` for no expiry, or ``False`` to skip caching."""
    if isinstance(expiration, bool):
        return default_expiration if expiration else False
    if expiration == CACHE_FOREVER:
        return None
    if isinstance(expiration, int):
        return expiration
    if callable(expiration):
        resolved: Any = expiration(request)
        if resolved is False:
            return False
        if resolved is True:
            return default_expiration
        if resolved is None or resolved == CACHE_FOREVER:
            return None
        if isinstance(resolved, (int, timedelta)):
            return resolved
    return False


def _is_non_positive_ttl(ttl: int | timedelta) -> bool:
    """Return True when ``ttl`` is zero or negative."""
    if isinstance(ttl, timedelta):
        return ttl.total_seconds() <= 0
    return ttl <= 0


def _decode_cached_envelope(raw_cached: Any) -> CachedResponseEnvelope | None:
    """Decode cached bytes into ``_CachedResponseEnvelope``, returning ``None`` on corrupt payloads."""
    if not isinstance(raw_cached, (bytes, bytearray, memoryview)):
        return None
    try:
        envelope = decode_cached_response(raw_cached)
    except (msgspec.MsgspecError, TypeError, ValueError):
        return None
    if not (100 <= envelope.status <= 599):
        return None
    return envelope


def _build_cached_hit_response(raw_cached: Any, request_id: int) -> Response | None:
    """Reconstruct a native ``Response`` from valid cached bytes, or ``None`` when corrupt."""
    envelope = _decode_cached_envelope(raw_cached)
    if envelope is None:
        return None
    headers = list(envelope.headers) if envelope.headers else None
    return Response(
        status=envelope.status,
        body=envelope.body,
        headers=headers,
        request_id=request_id,
    )


def _materialize_cached_response(
    raw: Any,
    request_id: int,
    status_code: int,
    content_type: ResponseContentType,
    type_encoders: TypeEncoders,
) -> Response:
    """Materialize a cacheable handler result into a native ``Response`` with route content types."""
    prepared = apply_content_type(raw, request_id, status_code, content_type, type_encoders)
    if prepared is None and status_code in {204, 304}:
        return Response(status=status_code, body=b"", request_id=request_id)
    return materialize_response(prepared, request_id, status_code, type_encoders)


def _prepare_cache_write(
    raw: Any,
    request: Request,
    *,
    status_code: int,
    content_type: ResponseContentType,
    type_encoders: TypeEncoders,
    response_filter: Callable[[int], bool],
    expiration: CacheExpiration,
    default_expiration: int,
) -> tuple[Any, bytes | None, int | timedelta | None]:
    """Return ``(dispatch_value, encoded_payload, ttl)`` skipping uncacheable or filtered responses."""
    if _is_uncacheable_result(raw, status_code):
        return raw, None, None
    response = _materialize_cached_response(
        raw,
        request.request_id,
        status_code,
        content_type,
        type_encoders,
    )
    raw_headers = response.headers
    if not response_filter(response.status) or _has_set_cookie_header(raw_headers):
        return response, None, None
    ttl = _resolve_cache_ttl(expiration, default_expiration, request)
    if ttl is False or (ttl is not None and _is_non_positive_ttl(ttl)):
        return response, None, None
    str_headers = to_str_header_pairs(raw_headers)
    payload = encode_cached_response(response.status, str_headers, response.body)
    return response, payload, ttl


_CACHE_LOGGER = logging.getLogger(__name__)


def _wrap_response_cache_spec(spec: HandlerSpec, route_cache: CompiledRouteCache) -> HandlerSpec:
    """Wrap a compiled ``HandlerSpec`` invoker with sync-memory or async store response caching."""
    base_invoker = spec.invoker
    base_is_async = spec.is_async
    base_in_thread = spec.sync_to_thread
    status_code = spec.status_code
    content_type = spec.content_type
    type_encoders = spec.exception_context.type_encoders if spec.exception_context is not None else None
    config = route_cache.config
    store = route_cache.store
    expiration = route_cache.expiration
    key_builder = route_cache.key_builder
    response_filter = config.cache_response_filter
    default_expiration = config.default_expiration

    sync_memory = None if base_is_async else _resolve_sync_memory_store(store)
    if sync_memory is not None:
        memory_backend, memory_state = sync_memory

        def _invoke_cached_sync(request: Request) -> Any:
            key = key_builder(request)
            raw_cached = memory_backend._get_sync(key)
            if raw_cached is not None:
                cached_resp = _build_cached_hit_response(raw_cached, request.request_id)
                if cached_resp is not None:
                    return cached_resp
                try:
                    memory_state.delete(key)
                except Exception:
                    _CACHE_LOGGER.debug("Failed to delete malformed cached response for %r", key, exc_info=True)
            raw = base_invoker(request)
            result, payload, ttl = _prepare_cache_write(
                raw,
                request,
                status_code=status_code,
                content_type=content_type,
                type_encoders=type_encoders,
                response_filter=response_filter,
                expiration=expiration,
                default_expiration=default_expiration,
            )
            if payload is not None:
                memory_state.set(key, payload, ttl_seconds(ttl) if ttl is not None else None)
            return result

        return msgspec.structs.replace(
            spec,
            invoker=name_invoker(_invoke_cached_sync, "_invoke_cached_sync"),
        )

    async def _invoke_cached_async(request: Request) -> Any:
        key = key_builder(request)
        raw_cached = await store.get(key)
        if raw_cached is not None:
            cached_resp = _build_cached_hit_response(raw_cached, request.request_id)
            if cached_resp is not None:
                return cached_resp
            try:
                await store.delete(key)
            except Exception:
                _CACHE_LOGGER.debug("Failed to delete malformed cached response for %r", key, exc_info=True)
        if base_is_async:
            raw = await base_invoker(request)
        elif base_in_thread:
            raw = await asyncio.get_running_loop().run_in_executor(
                get_worker_executor(),
                functools.partial(contextvars.copy_context().run, base_invoker, request),
            )
        else:
            raw = base_invoker(request)
        if inspect.isawaitable(raw):
            raw = await raw
        result, payload, ttl = _prepare_cache_write(
            raw,
            request,
            status_code=status_code,
            content_type=content_type,
            type_encoders=type_encoders,
            response_filter=response_filter,
            expiration=expiration,
            default_expiration=default_expiration,
        )
        if payload is not None:
            await store.set(key, payload, expires_in=ttl)
        return result

    return msgspec.structs.replace(
        spec,
        is_async=True,
        sync_to_thread=False,
        invoker=name_invoker(_invoke_cached_async, "_invoke_cached_async"),
    )


def _resolve_inertia_cache_hooks(
    inertia_plugin: Any,
    handler: Callable[..., Any],
) -> tuple[type[Any] | None, Any, Any, bool]:
    """Resolve optional Inertia response hooks when ``handler`` may return an ``InertiaResponse``."""
    if inertia_plugin is None:
        return None, None, None, False
    response_cls: type[Any] = inertia_plugin.response_type
    registered_route: Route | None = getattr(handler, "__vertebra_bound_route__", None)
    target = registered_route.handler if registered_route is not None else handler
    if not _may_return_type(target, response_cls):
        return None, None, None, False
    return (
        response_cls,
        inertia_plugin.sync_middleware,
        inertia_plugin.async_middleware,
        bool(inertia_plugin.has_async_ssr),
    )


def _execute_guarded_miss_sync(
    plan: CompiledHandlerPlan,
    request: Request,
    validated: Any,
    req_ctx: DIContext | None,
    build_seeds: SeedBuilder,
) -> Any:
    """Invoke a synchronous guarded route handler on a response-cache miss."""
    handler = plan.handler
    compiled_plans = plan.compiled_plans
    registry = plan.route_registry
    app_ctx = plan.bound_app_ctx
    handler_idx = plan.handler_scope_index
    if req_ctx is not None:
        if plan.has_handler_scope and registry is not None and handler_idx is not None:
            with DIContext._create_fast(registry, "handler", handler_idx, parent=req_ctx) as handler_ctx:
                return handler(*assemble_sync_args(compiled_plans, request, validated, handler_ctx))
        return handler(*assemble_sync_args(compiled_plans, request, validated, req_ctx))
    if plan.can_use_sync_fast and plan.has_di_params and registry is not None:
        call_args = assemble_sync_fast_args(
            compiled_plans,
            request,
            validated,
            registry,
            app_ctx,
            build_seeds(request),
            plan.req_scope_index,
            handler_idx,
        )
        return handler(*call_args)
    if plan.has_handler_scope and registry is not None and handler_idx is not None:
        with DIContext._create_fast(
            registry, "handler", handler_idx, parent=app_ctx, request_params=validated
        ) as handler_ctx:
            return handler(*assemble_sync_args(compiled_plans, request, validated, handler_ctx))
    return handler(*assemble_sync_args(compiled_plans, request, validated, app_ctx))


def _bind_context_call[T](fn: Callable[..., T], *args: Any) -> Callable[[], T]:
    """Capture the current contextvars snapshot and return a zero-arg callable for ``run_in_executor``."""
    ctx = contextvars.copy_context()

    def _run() -> T:
        return ctx.run(fn, *args)

    return _run


async def _call_handler_for_cached_async(
    plan: CompiledHandlerPlan,
    call_args: Sequence[Any],
    *,
    offload_to_thread: bool,
) -> Any:
    """Execute ``plan.handler`` from an async cache invoker without splitting DI across threads."""
    raw: Any
    if offload_to_thread:
        raw = await asyncio.get_running_loop().run_in_executor(
            get_worker_executor(),
            functools.partial(contextvars.copy_context().run, plan.handler, *call_args),
        )
    else:
        raw = plan.handler(*call_args)
    if plan.handler_is_async or inspect.isawaitable(raw):
        return await raw
    return raw


async def _execute_guarded_miss_async(
    plan: CompiledHandlerPlan,
    request: Request,
    validated: Any,
    req_ctx: DIContext | None,
) -> Any:
    """Invoke an async or async-store guarded route handler on a response-cache miss."""
    compiled_plans = plan.compiled_plans
    registry = plan.route_registry
    app_ctx = plan.bound_app_ctx
    handler_idx = plan.handler_scope_index
    if req_ctx is not None:
        if plan.has_handler_scope and registry is not None and handler_idx is not None:
            async with DIContext._create_fast(registry, "handler", handler_idx, parent=req_ctx) as handler_ctx:
                args = await assemble_async_args(compiled_plans, request, validated, handler_ctx)
                return await _call_handler_for_cached_async(plan, args, offload_to_thread=False)
        args = await assemble_async_args(compiled_plans, request, validated, req_ctx)
        return await _call_handler_for_cached_async(plan, args, offload_to_thread=False)
    if plan.has_handler_scope and registry is not None and handler_idx is not None:
        async with DIContext._create_fast(
            registry, "handler", handler_idx, parent=app_ctx, request_params=validated
        ) as handler_ctx:
            args = await assemble_async_args(compiled_plans, request, validated, handler_ctx)
            return await _call_handler_for_cached_async(plan, args, offload_to_thread=False)
    if plan.has_di_params and app_ctx is not None:
        args = await assemble_async_args(compiled_plans, request, validated, app_ctx)
    else:
        args = assemble_sync_args(compiled_plans, request, validated, app_ctx)
    return await _call_handler_for_cached_async(plan, args, offload_to_thread=plan.resolved_sync_to_thread)


def _build_guarded_cached_sync_spec(
    plan: CompiledHandlerPlan,
    memory_backend: Any,
    memory_state: Any,
    *,
    content_type: ResponseContentType,
    exception_context: ExceptionDispatchContext | None,
    type_encoders: Any,
    build_seeds: SeedBuilder,
    pre_guard: Any,
    post_guard: Any,
    inertia_cls: Any,
    inertia_sync_mw: Any,
    key_builder: Any,
    response_filter: Any,
    expiration: Any,
    default_expiration: Any,
) -> HandlerSpec:
    guards = plan.guard_plans
    registry = plan.route_registry
    app_ctx = plan.bound_app_ctx
    req_idx = plan.req_scope_index
    has_req_scope = plan.has_req_scope
    capture = plan.capture_response_status
    status_code = plan.status_code
    guard_fallback_ctx = app_ctx if registry is not None else None

    def _lookup_and_run_sync(
        request: Request,
        validated: Any,
        cached_path: Any,
        req_ctx: DIContext | None,
    ) -> tuple[Any, str | None, bytes | None, int | timedelta | None]:
        key = key_builder(request)
        raw_cached = memory_backend._get_sync(key)
        if raw_cached is not None:
            cached_resp = _build_cached_hit_response(raw_cached, request.request_id)
            if cached_resp is not None:
                if capture and req_ctx is not None:
                    req_ctx.response_status = cached_resp.status
                return cached_resp, None, None, None
            try:
                memory_state.delete(key)
            except Exception:
                _CACHE_LOGGER.debug("Failed to delete malformed cached response for %r", key, exc_info=True)
        post_validated = post_guard(request, validated, cached_path, req_ctx)
        raw = _execute_guarded_miss_sync(plan, request, post_validated, req_ctx, build_seeds)
        if inertia_cls is not None and isinstance(raw, inertia_cls):
            raw = inertia_sync_mw.process(request, raw)
        result, payload, ttl = _prepare_cache_write(
            raw,
            request,
            status_code=status_code,
            content_type=content_type,
            type_encoders=type_encoders,
            response_filter=response_filter,
            expiration=expiration,
            default_expiration=default_expiration,
        )
        if capture and req_ctx is not None:
            req_ctx.response_status = direct_submit_status(result, status_code)
        return result, key, payload, ttl

    def _invoke_cached_sync(request: Request) -> Any:
        validated, cached_path = pre_guard(request)
        if has_req_scope and registry is not None and req_idx is not None:
            with DIContext._create_fast(
                registry,
                "request",
                req_idx,
                parent=app_ctx,
                seeds=build_seeds(request),
                request_params=validated,
            ) as req_ctx:
                enforce_guards_sync(guards, request, req_ctx, validated, app_ctx)
                result, key, payload, ttl = _lookup_and_run_sync(request, validated, cached_path, req_ctx)
        else:
            enforce_guards_sync(guards, request, guard_fallback_ctx, validated, app_ctx)
            result, key, payload, ttl = _lookup_and_run_sync(request, validated, cached_path, None)
        if key is not None and payload is not None:
            memory_state.set(key, payload, ttl_seconds(ttl) if ttl is not None else None)
        return result

    return HandlerSpec(
        has_params=plan.has_params,
        is_async=False,
        param_names=plan.params,
        invoker=name_invoker(_invoke_cached_sync, "_invoke_cached_sync"),
        sync_to_thread=plan.resolved_sync_to_thread,
        status_code=status_code,
        exception_context=exception_context,
        content_type=content_type,
    )


def _build_guarded_cached_threaded_spec(
    plan: CompiledHandlerPlan,
    route_cache: CompiledRouteCache,
    *,
    content_type: ResponseContentType,
    exception_context: ExceptionDispatchContext | None,
    type_encoders: Any,
    build_seeds: SeedBuilder,
    pre_guard: Any,
    post_guard: Any,
    inertia_cls: Any,
    inertia_sync_mw: Any,
    inertia_async_mw: Any,
    inertia_is_async: bool,
) -> HandlerSpec:
    guards = plan.guard_plans
    registry = plan.route_registry
    app_ctx = plan.bound_app_ctx
    req_idx = plan.req_scope_index
    has_req_scope = plan.has_req_scope
    capture = plan.capture_response_status
    status_code = plan.status_code
    guard_fallback_ctx = app_ctx if registry is not None else None
    config = route_cache.config
    store = route_cache.store
    expiration = route_cache.expiration
    key_builder = route_cache.key_builder
    response_filter = config.cache_response_filter
    default_expiration = config.default_expiration

    def _run_threaded_guards(request: Request) -> tuple[Any, Any]:
        validated, cached_path = pre_guard(request)
        enforce_guards_sync(guards, request, guard_fallback_ctx, validated, app_ctx)
        return validated, cached_path

    def _execute_miss(
        request: Request,
        validated: Any,
        cached_path: Any,
        req_ctx: DIContext | None,
    ) -> tuple[Any, bytes | None, int | timedelta | None]:
        post_validated = post_guard(request, validated, cached_path, req_ctx)
        raw = _execute_guarded_miss_sync(plan, request, post_validated, req_ctx, build_seeds)
        if inertia_cls is not None and not inertia_is_async and isinstance(raw, inertia_cls):
            raw = inertia_sync_mw.process(request, raw)
        if inertia_is_async and inertia_cls is not None and isinstance(raw, inertia_cls):
            if capture and req_ctx is not None:
                req_ctx.response_status = direct_submit_status(raw, status_code)
            return raw, None, None
        result, payload, ttl = _prepare_cache_write(
            raw,
            request,
            status_code=status_code,
            content_type=content_type,
            type_encoders=type_encoders,
            response_filter=response_filter,
            expiration=expiration,
            default_expiration=default_expiration,
        )
        if capture and req_ctx is not None:
            req_ctx.response_status = direct_submit_status(result, status_code)
        return result, payload, ttl

    def _run_threaded_miss(
        request: Request,
        validated: Any,
        cached_path: Any,
    ) -> tuple[Any, bytes | None, int | timedelta | None]:
        if has_req_scope and registry is not None and req_idx is not None:
            with DIContext._create_fast(
                registry,
                "request",
                req_idx,
                parent=app_ctx,
                seeds=build_seeds(request),
                request_params=validated,
            ) as req_ctx:
                return _execute_miss(request, validated, cached_path, req_ctx)
        return _execute_miss(request, validated, cached_path, None)

    async def _invoke_cached_threaded(request: Request) -> Any:
        loop = asyncio.get_running_loop()
        executor = get_worker_executor()
        validated, cached_path = await loop.run_in_executor(
            executor,
            _bind_context_call(_run_threaded_guards, request),
        )
        key = key_builder(request)
        raw_cached = await store.get(key)
        if raw_cached is not None:
            cached_resp = _build_cached_hit_response(raw_cached, request.request_id)
            if cached_resp is not None:
                return cached_resp
            try:
                await store.delete(key)
            except Exception:
                _CACHE_LOGGER.debug("Failed to delete malformed cached response for %r", key, exc_info=True)
        result, payload, ttl = await loop.run_in_executor(
            executor,
            _bind_context_call(_run_threaded_miss, request, validated, cached_path),
        )
        if inertia_is_async and inertia_cls is not None and isinstance(result, inertia_cls):
            raw = await inertia_async_mw.process(request, result)
            result, payload, ttl = _prepare_cache_write(
                raw,
                request,
                status_code=status_code,
                content_type=content_type,
                type_encoders=type_encoders,
                response_filter=response_filter,
                expiration=expiration,
                default_expiration=default_expiration,
            )
        if payload is not None:
            await store.set(key, payload, expires_in=ttl)
        return result

    return HandlerSpec(
        has_params=plan.has_params,
        is_async=True,
        param_names=plan.params,
        invoker=name_invoker(_invoke_cached_threaded, "_invoke_cached_async"),
        sync_to_thread=False,
        status_code=status_code,
        exception_context=exception_context,
        content_type=content_type,
    )


def _compile_guarded_cached_spec(
    plan: CompiledHandlerPlan,
    route_cache: CompiledRouteCache,
    *,
    content_type: ResponseContentType,
    exception_context: ExceptionDispatchContext | None,
    inertia_plugin: Any,
    handler: Callable[..., Any],
) -> HandlerSpec:
    """Compile a guarded cached ``HandlerSpec`` that runs guards before cache lookups in one request scope."""
    guards = plan.guard_plans
    registry = plan.route_registry
    app_ctx = plan.bound_app_ctx
    req_idx = plan.req_scope_index
    has_req_scope = plan.has_req_scope
    capture = plan.capture_response_status
    status_code = plan.status_code
    type_encoders = exception_context.type_encoders if exception_context is not None else None
    guard_fallback_ctx = app_ctx if registry is not None else None
    build_seeds = bind_request_seed_builder(plan.seed_request, plan.bound_route, plan.seed_route)
    pre_guard, post_guard = bind_guard_param_readers(
        plan.guard_compiled_params,
        plan.deferred_compiled_params,
        plan.guard_path_extractor,
        plan.deferred_path_extractor,
    )
    inertia_cls, inertia_sync_mw, inertia_async_mw, inertia_is_async = _resolve_inertia_cache_hooks(
        inertia_plugin, handler
    )
    config = route_cache.config
    store = route_cache.store
    expiration = route_cache.expiration
    key_builder = route_cache.key_builder
    response_filter = config.cache_response_filter
    default_expiration = config.default_expiration

    sync_memory = None if (plan.effective_is_async or inertia_is_async) else _resolve_sync_memory_store(store)
    if sync_memory is not None:
        memory_backend, memory_state = sync_memory
        return _build_guarded_cached_sync_spec(
            plan,
            memory_backend,
            memory_state,
            content_type=content_type,
            exception_context=exception_context,
            type_encoders=type_encoders,
            build_seeds=build_seeds,
            pre_guard=pre_guard,
            post_guard=post_guard,
            inertia_cls=inertia_cls,
            inertia_sync_mw=inertia_sync_mw,
            key_builder=key_builder,
            response_filter=response_filter,
            expiration=expiration,
            default_expiration=default_expiration,
        )

    if plan.resolved_sync_to_thread and not plan.guards_need_req_scope:
        return _build_guarded_cached_threaded_spec(
            plan,
            route_cache,
            content_type=content_type,
            exception_context=exception_context,
            type_encoders=type_encoders,
            build_seeds=build_seeds,
            pre_guard=pre_guard,
            post_guard=post_guard,
            inertia_cls=inertia_cls,
            inertia_sync_mw=inertia_sync_mw,
            inertia_async_mw=inertia_async_mw,
            inertia_is_async=inertia_is_async,
        )

    async def _lookup_and_run_async(
        request: Request,
        validated: Any,
        cached_path: Any,
        req_ctx: DIContext | None,
        *,
        use_sync_miss: bool = False,
    ) -> tuple[Any, str | None, bytes | None, int | timedelta | None]:
        key = key_builder(request)
        raw_cached = await store.get(key)
        if raw_cached is not None:
            cached_resp = _build_cached_hit_response(raw_cached, request.request_id)
            if cached_resp is not None:
                if capture and req_ctx is not None:
                    req_ctx.response_status = cached_resp.status
                return cached_resp, None, None, None
            try:
                await store.delete(key)
            except Exception:
                _CACHE_LOGGER.debug("Failed to delete malformed cached response for %r", key, exc_info=True)
        post_validated = post_guard(request, validated, cached_path, req_ctx)
        raw = (
            _execute_guarded_miss_sync(plan, request, post_validated, req_ctx, build_seeds)
            if use_sync_miss
            else await _execute_guarded_miss_async(plan, request, post_validated, req_ctx)
        )
        if use_sync_miss and inspect.isawaitable(raw):
            raw = await raw
        if inertia_cls is not None and isinstance(raw, inertia_cls):
            raw = (
                inertia_sync_mw.process(request, raw) if use_sync_miss else await inertia_async_mw.process(request, raw)
            )
        result, payload, ttl = _prepare_cache_write(
            raw,
            request,
            status_code=status_code,
            content_type=content_type,
            type_encoders=type_encoders,
            response_filter=response_filter,
            expiration=expiration,
            default_expiration=default_expiration,
        )
        if capture and req_ctx is not None:
            req_ctx.response_status = direct_submit_status(result, status_code)
        return result, key, payload, ttl

    use_sync_req = not plan.effective_is_async and not inertia_is_async

    async def _invoke_cached_async(request: Request) -> Any:
        validated, cached_path = pre_guard(request)
        if has_req_scope and registry is not None and req_idx is not None:
            if use_sync_req:
                with DIContext._create_fast(
                    registry,
                    "request",
                    req_idx,
                    parent=app_ctx,
                    seeds=build_seeds(request),
                    request_params=validated,
                ) as req_ctx:
                    enforce_guards_sync(guards, request, req_ctx, validated, app_ctx)
                    result, key, payload, ttl = await _lookup_and_run_async(
                        request, validated, cached_path, req_ctx, use_sync_miss=True
                    )
            else:
                async with DIContext._create_fast(
                    registry,
                    "request",
                    req_idx,
                    parent=app_ctx,
                    seeds=build_seeds(request),
                    request_params=validated,
                ) as req_ctx:
                    await enforce_guards_async(guards, request, req_ctx, validated, app_ctx)
                    result, key, payload, ttl = await _lookup_and_run_async(request, validated, cached_path, req_ctx)
        else:
            await enforce_guards_async(guards, request, guard_fallback_ctx, validated, app_ctx)
            result, key, payload, ttl = await _lookup_and_run_async(request, validated, cached_path, None)
        if key is not None and payload is not None:
            await store.set(key, payload, expires_in=ttl)
        return result

    return HandlerSpec(
        has_params=plan.has_params,
        is_async=True,
        param_names=plan.params,
        invoker=name_invoker(_invoke_cached_async, "_invoke_cached_async"),
        sync_to_thread=False,
        status_code=status_code,
        exception_context=exception_context,
        content_type=content_type,
    )
