"""Vertebra request batch partitioning, pre-compiled parameter/DI extraction, and dispatch execution."""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import dataclasses
import functools
import inspect
import logging
import os
import threading
import types
from collections.abc import AsyncIterable, Callable, Coroutine, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from types import MappingProxyType
from typing import TYPE_CHECKING, Annotated, Any, Final, Literal, Union, cast, get_args, get_origin, get_type_hints

import msgspec

from vertebra._vertebra import (
    STREAM_FLAG_ERROR,
    STREAM_FLAG_FINAL,
    STREAM_FLAG_HEADERS_SENT,
    STREAM_FLAG_STREAMING,
    GrpcResponseStream,
    Request,
    RequestBatch,
    Response,
    TopicSubscription,
    drive_native_batch,
    submit_batch_raw,
    submit_response,
    submit_response_raw,
    submit_stream_frame,
    submit_topic_subscription,
)
from vertebra._vertebra import (
    ArrowCursor as RustArrowCursor,
)
from vertebra.db.arrow import ArrowCursor
from vertebra.framework._app import State, Vertebra
from vertebra.framework._exceptions import NotFoundException, get_exception_handler
from vertebra.framework._router import (
    ParamSpec,
    Route,
    _compile_path_extractor,
)
from vertebra.framework.di import (
    DependencyKey,
    DIContext,
    DIRegistrationError,
    DIRegistry,
    DIScopeError,
    MissingProviderError,
    MissingSeedError,
    Provider,
    inspect_callable_bindings,
)
from vertebra.framework.params import (
    ParamDeclaration,
    ParamKey,
    RequestParams,
    apply_layer_parameters,
    compile_request_params,
    extract_param_declaration,
)
from vertebra.framework.security import (
    Guard,
    PermissionDeniedError,
    Principal,
    SecurityContext,
    collect_guard_security_keys,
)
from vertebra.server._exception_policy import (
    ExceptionDispatchContext,
    apply_before_send_async,
    apply_before_send_sync,
    handle_exception_async,
    handle_exception_sync,
)
from vertebra.server._fastpath import serialize_fastpath_special_result
from vertebra.server._loops import spawn_loop_task
from vertebra.storage._streaming import StreamingStorageResponse
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from vertebra.server._loops import EventLoopPool

__all__ = (
    "BatchDispatchPlan",
    "HandlerSpec",
    "_DEFAULT_ASGI_BATCH_TIMEOUT_SECONDS",
    "_JSON_CONTENT_TYPE_COMPACT",
    "_MOUNT_HANDLER_MASK",
    "_MOUNT_INDEX_MASK",
    "_RAW_BUFFER_TYPES",
    "_REALTIME_HANDLER_ID",
    "_WEBSOCKET_HANDLER_ID",
    "_ZPAGES_HANDLER_ID",
    "_AsyncErrorStub",
    "_await_async_item",
    "_guard_native_coro",
    "_is_potential_special_return",
    "_resolve_asgi_batch_timeout",
    "_runs_before_send",
    "_schedule_coros",
    "_submit_coerced",
    "_try_submit_native_special_return",
    "compile_handler_spec",
    "compile_handler_table",
    "dispatch_batch",
    "get_worker_executor",
    "partition_batch",
    "shutdown_worker_executor",
)

log = logging.getLogger(__name__)

_DEFAULT_ASGI_BATCH_TIMEOUT_SECONDS: float = 30.0
_EXECUTOR_LOCK = threading.Lock()
_WORKER_EXECUTOR: ThreadPoolExecutor | None = None
_JSON_CONTENT_TYPE_COMPACT = b"\x0ccontent-type\x10\x00application/json"
_RAW_BUFFER_TYPES = (bytes, bytearray, memoryview)
_PLAIN_RETURN_TYPES: Final = (dict, list, bool, int, float, bytes, bytearray, memoryview, str, Response)
_DIRECT_SUBMIT_TYPES: Final = (ArrowCursor, RustArrowCursor, StreamingStorageResponse)
_MOUNT_HANDLER_MASK = 0xFFFF_0000_0000_0000
_MOUNT_INDEX_MASK = 0xFFFF
_ZPAGES_HANDLER_ID: int = 0xFFFE_0000_0000_0001
_REALTIME_HANDLER_ID: int = 0xFFFE_0000_0000_0002
_WEBSOCKET_HANDLER_ID: int = 0xFFFE_0000_0000_0003
_FRAMEWORK_SEED_TYPES: frozenset[type[Any]] = frozenset({Request, Vertebra, State, SecurityContext, Principal})
_EMPTY_PARAM_MAP: MappingProxyType[str, Any] = MappingProxyType({})
_EMPTY_VALIDATED_PARAMS: MappingProxyType[ParamKey, Any] = MappingProxyType({})
_EMPTY_SEED_MAP: MappingProxyType[DependencyKey, Any] = MappingProxyType({})
_DEFAULT_EXCEPTION_CONTEXT: Final[ExceptionDispatchContext] = ExceptionDispatchContext()
_SYNTHETIC_NOT_FOUND: Final[NotFoundException] = NotFoundException()
_GUARD_DI_SCOPES: Final[frozenset[str]] = frozenset({"app", "request"})
_UNRESOLVED_GUARD_ARG: Final[object] = object()

type _ParamExtractor = Callable[[Any], Mapping[ParamKey, Any]]
type _PreGuardReader = Callable[[Any], tuple[Mapping[ParamKey, Any], Mapping[str, Any] | None]]
type _PostGuardReader = Callable[
    [Any, Mapping[ParamKey, Any], Mapping[str, Any] | None, DIContext | None],
    Mapping[ParamKey, Any],
]

type _GuardArgKind = Literal[
    "request",
    "route",
    "state",
    "app",
    "security_context",
    "principal",
    "di_context",
    "param",
    "di",
]


class _AsyncErrorStub(msgspec.Struct, frozen=True, gc=False):
    """Lightweight request metadata carrier avoiding BatchSnapshot retention across await."""

    request_id: int
    method: str = "-"
    path: str = "-"


class _GuardArg(msgspec.Struct, frozen=True, gc=False):
    """Pre-compiled argument binding descriptor for a single callable guard parameter."""

    kind: _GuardArgKind
    key: Any = None
    has_default: bool = False
    default: Any = None
    allows_none: bool = False
    is_seed: bool = False
    scope_index: int = -1


class _GuardPlan(msgspec.Struct, frozen=True, gc=False):
    """Pre-compiled execution plan for a single route guard."""

    guard: Callable[..., Any]
    is_security_guard: bool = False
    is_async: bool = False
    args: tuple[_GuardArg, ...] = ()
    security_ctx_di_key: Any = None
    principal_di_key: Any = None
    security_ctx_scope_index: int = -1
    principal_scope_index: int = -1


class _ParamPlan(msgspec.Struct, frozen=True, gc=False):
    """Pre-compiled extraction plan for a single handler parameter."""

    name: str
    kind: str
    param_key: ParamKey | None = None
    di_key: DependencyKey | None = None
    scope_index: int = -1
    has_default: bool = False
    default: Any = None
    allows_none: bool = False
    is_seed: bool = False


class HandlerSpec(msgspec.Struct, frozen=True, gc=False):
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
    arg_resolver: Callable[[Any], tuple[Any, ...]] | None = None
    """Optional pre-compiled callable resolving positional arguments from a `Request`."""
    exception_context: ExceptionDispatchContext | None = None
    """Optional route-scoped exception handling, hook, and debug context."""


def compile_handler_spec(
    handler: Callable[..., Any],
    *,
    sync_to_thread: bool | None = None,
    route: Route | None = None,
    di_registry: DIRegistry | None = None,
    app_di_context: DIContext | None = None,
) -> HandlerSpec:
    """Compile one-shot request parameters, DI v3 plans, guards, and invocation strategy for a handler."""
    bound_app_ctx: DIContext | None = app_di_context or getattr(handler, "__vertebra_app_di_context__", None)
    spec = _compile_handler_spec_core(
        handler,
        sync_to_thread=sync_to_thread,
        route=route,
        di_registry=di_registry,
        app_di_context=app_di_context,
    )
    if bound_app_ctx is not None:
        app_state = bound_app_ctx.seeds.get(State)
        inertia_plugin = app_state.get("inertia_plugin") if isinstance(app_state, Mapping) else None
        if inertia_plugin is not None:
            return _wrap_inertia_handler_spec(spec, inertia_plugin, handler)
    return spec


class _ResolvedHandlerContext(msgspec.Struct, frozen=True, gc=False):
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


class _CompiledHandlerPlan(msgspec.Struct, frozen=True, gc=False):
    """Compile-time parameter, guard, and DI scope plan produced in step 2 of spec compilation."""

    handler: Callable[..., Any]
    params: tuple[str, ...]
    has_params: bool
    handler_is_async: bool
    effective_is_async: bool
    resolved_sync_to_thread: bool
    status_code: int
    route_exception_context: ExceptionDispatchContext | None
    compiled_plans: tuple[_ParamPlan, ...]
    guard_plans: tuple[_GuardPlan, ...]
    route_registry: DIRegistry | None
    bound_app_ctx: DIContext | None
    req_scope_index: int | None
    handler_scope_index: int | None
    has_di_params: bool
    has_di_context_param: bool
    has_async_di: bool
    has_gen_di: bool
    can_use_sync_fast: bool
    seed_request: bool
    has_req_scope: bool
    has_handler_scope: bool
    compiled_params: RequestParams | None
    guard_compiled_params: RequestParams | None
    deferred_compiled_params: RequestParams | None
    path_extractor: Callable[[Any], dict[str, Any]] | None
    guard_path_extractor: Callable[[Any], dict[str, Any]] | None
    deferred_path_extractor: Callable[[Any], dict[str, Any]] | None


def _read_empty_path(_request: Any) -> Mapping[str, Any]:
    """Return the shared empty path-parameter mapping for routes without path parameters."""
    return _EMPTY_PARAM_MAP


def _extract_empty_validated(_request: Any) -> Mapping[ParamKey, Any]:
    """Return the shared empty validated-parameter mapping for routes without declared parameters."""
    return _EMPTY_VALIDATED_PARAMS


def _pre_guard_empty(_request: Any) -> tuple[dict[ParamKey, Any], None]:
    """Return a fresh empty mutable parameter dict before guard execution."""
    return {}, None


def _post_guard_noop(
    _request: Any,
    validated: Mapping[ParamKey, Any],
    _cached_path: Mapping[str, Any] | None,
    _req_ctx: DIContext | None,
) -> Mapping[ParamKey, Any]:
    """Return already-extracted guard parameters unchanged when no deferred parameters exist."""
    return validated


def _bind_param_extractor(
    compiled_params: RequestParams | None,
    path_extractor: Callable[[Any], dict[str, Any]] | None,
) -> Callable[[Any], Mapping[ParamKey, Any]]:
    """Bind a compile-time request parameter extractor with zero per-request None checks."""
    if compiled_params is None:
        return _extract_empty_validated
    extract = compiled_params.extract_and_validate
    if path_extractor is None:
        return extract

    def _extract_with_path(
        request: Any,
        _extract: Callable[..., dict[ParamKey, Any]] = extract,
        _read_path: Callable[[Any], dict[str, Any]] = path_extractor,
    ) -> dict[ParamKey, Any]:
        return _extract(request, _read_path(request))

    return _extract_with_path


def _bind_guard_param_readers(
    guard_params: RequestParams | None,
    deferred_params: RequestParams | None,
    guard_path_extractor: Callable[[Any], dict[str, Any]] | None,
    deferred_path_extractor: Callable[[Any], dict[str, Any]] | None,
) -> tuple[_PreGuardReader, _PostGuardReader]:
    """Bind pre-guard and post-guard parameter extractors once at route compile time."""
    if guard_params is None:
        pre_reader: _PreGuardReader = _pre_guard_empty
    elif guard_path_extractor is None:
        guard_extract = guard_params.extract_and_validate

        def _pre_guard_no_path(
            request: Any,
            _extract: Callable[..., dict[ParamKey, Any]] = guard_extract,
        ) -> tuple[dict[ParamKey, Any], None]:
            return _extract(request), None

        pre_reader = _pre_guard_no_path
    else:
        guard_extract = guard_params.extract_and_validate

        def _pre_guard_with_path(
            request: Any,
            _extract: Callable[..., dict[ParamKey, Any]] = guard_extract,
            _read_path: Callable[[Any], dict[str, Any]] = guard_path_extractor,
        ) -> tuple[dict[ParamKey, Any], dict[str, Any]]:
            path_map = _read_path(request)
            return _extract(request, path_map), path_map

        pre_reader = _pre_guard_with_path

    if deferred_params is None:
        post_reader: _PostGuardReader = _post_guard_noop
    else:
        deferred_extract = deferred_params.extract_and_validate
        read_deferred_path = deferred_path_extractor if deferred_path_extractor is not None else _read_empty_path

        def _post_guard_extract(
            request: Any,
            validated: Mapping[ParamKey, Any],
            cached_path: Mapping[str, Any] | None,
            req_ctx: DIContext | None,
            _extract: Callable[..., dict[ParamKey, Any]] = deferred_extract,
            _read_path: Callable[[Any], Mapping[str, Any]] = read_deferred_path,
        ) -> Mapping[ParamKey, Any]:
            path_map = cached_path if cached_path is not None else _read_path(request)
            deferred_vals = _extract(request, path_map)
            if isinstance(validated, dict):
                validated.update(deferred_vals)
                merged: Mapping[ParamKey, Any] = validated
            else:
                merged = deferred_vals
            if req_ctx is not None:
                req_ctx.update_request_params(deferred_vals)
            return merged

        post_reader = _post_guard_extract

    return pre_reader, post_reader


def _resolve_handler_context(
    handler: Callable[..., Any],
    *,
    route: Route | None = None,
    di_registry: DIRegistry | None = None,
    app_di_context: DIContext | None = None,
) -> _ResolvedHandlerContext:
    """Resolve bound route metadata, frozen DI registry, and request/handler scope indices."""
    registered_route: Route | None = getattr(handler, "__vertebra_bound_route__", None)
    bound_route = route or registered_route
    if bound_route is None:
        attached_routes: Sequence[Route] = getattr(handler, "__vertebra_routes__", ())
        if len(attached_routes) == 1:
            bound_route = attached_routes[0]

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
        route_registry = _build_default_route_registry(bound_route.dependencies)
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
        route_exception_context=_build_route_exception_context(bound_route, attached_app_hooks),
    )


def _compile_handler_param_plans(
    bindings: Sequence[Any],
    *,
    handler_name: str,
    route_registry: DIRegistry | None,
    path_param_names: frozenset[str],
) -> tuple[list[_ParamPlan], list[ParamDeclaration], list[DependencyKey], bool, bool, bool, bool]:
    """Classify handler bindings into _ParamPlan entries, parameter declarations, and DI metadata."""
    param_plans: list[_ParamPlan] = []
    handler_param_decls: list[ParamDeclaration] = []
    handler_di_keys: list[DependencyKey] = []
    has_di_params = False
    has_di_context_param = False
    has_async_di = False
    has_gen_di = False

    for binding in bindings:
        if binding.is_variadic:
            msg = f"Handler {handler_name!r} cannot declare variadic parameter {binding.name!r}"
            raise DIRegistrationError(msg)

        if binding.marker is None:
            inner_ann, inner_allows_none = _unwrap_optional_type(binding.annotation)
            if inner_ann is DIContext:
                has_di_context_param = True
                param_plans.append(
                    _ParamPlan(
                        name=binding.name,
                        kind="di_context",
                        has_default=binding.has_default,
                        default=binding.default,
                        allows_none=inner_allows_none,
                    )
                )
                continue

        if binding.marker is not None:
            dep_key = binding.dependency_key
            if dep_key is None:
                if binding.has_default:
                    param_plans.append(
                        _ParamPlan(
                            name=binding.name,
                            kind="default",
                            has_default=True,
                            default=binding.default,
                        )
                    )
                    continue
                msg = (
                    f"Handler {handler_name!r} parameter {binding.name!r} "
                    "declares a TypeDependency marker without a concrete type annotation"
                )
                raise DIRegistrationError(msg)

            if route_registry is not None and dep_key in route_registry.providers:
                plan = route_registry.get_plan(dep_key)
                _, allows_none = _unwrap_optional_type(binding.annotation)
                handler_di_keys.append(dep_key)
                has_di_params = True
                has_async_di = has_async_di or plan.is_subgraph_async or plan.requires_thread
                has_gen_di = has_gen_di or plan.is_subgraph_generator
                param_plans.append(
                    _ParamPlan(
                        name=binding.name,
                        kind="di",
                        di_key=dep_key,
                        scope_index=plan.scope_index,
                        has_default=binding.has_default,
                        default=binding.default,
                        allows_none=allows_none,
                        is_seed=plan.provider.is_seed,
                    )
                )
                continue

            if binding.has_default:
                param_plans.append(
                    _ParamPlan(
                        name=binding.name,
                        kind="default",
                        has_default=True,
                        default=binding.default,
                    )
                )
                continue

            raise MissingProviderError(
                dep_key,
                consumer=f"handler {handler_name!r} parameter {binding.name!r}",
            )

        seed_type, allows_none = _match_seed_annotation(binding.annotation, route_registry)
        if seed_type is not None:
            if seed_type is Request and (
                route_registry is None
                or Request not in route_registry.providers
                or route_registry.providers[Request].is_seed
            ):
                param_plans.append(
                    _ParamPlan(
                        name=binding.name,
                        kind="request",
                        has_default=binding.has_default,
                        default=binding.default,
                        allows_none=allows_none,
                    )
                )
                continue

            if route_registry is not None and seed_type in route_registry.providers:
                plan = route_registry.get_plan(seed_type)
                handler_di_keys.append(seed_type)
                has_di_params = True
                has_async_di = has_async_di or plan.is_subgraph_async or plan.requires_thread
                has_gen_di = has_gen_di or plan.is_subgraph_generator
                param_plans.append(
                    _ParamPlan(
                        name=binding.name,
                        kind="di",
                        di_key=seed_type,
                        scope_index=plan.scope_index,
                        has_default=binding.has_default,
                        default=binding.default,
                        allows_none=allows_none,
                        is_seed=plan.provider.is_seed,
                    )
                )
                continue

            param_plans.append(
                _ParamPlan(
                    name=binding.name,
                    kind="seed",
                    di_key=seed_type,
                    has_default=binding.has_default,
                    default=binding.default,
                    allows_none=allows_none,
                    is_seed=True,
                )
            )
            continue

        param_decl = extract_param_declaration(
            binding.name,
            binding.raw_annotation,
            has_default=binding.has_default,
            default=binding.default,
            path_param_names=path_param_names,
        )
        if param_decl is not None:
            handler_param_decls.append(param_decl)
            param_plans.append(
                _ParamPlan(
                    name=binding.name,
                    kind="param",
                    param_key=param_decl.param_key,
                    has_default=param_decl.has_default,
                    default=param_decl.default,
                )
            )
            continue

        msg = (
            f"Handler {handler_name!r} parameter {binding.name!r} has unsupported annotation "
            f"{binding.raw_annotation!r}; declare a typed Request/framework seed, an explicit "
            "Dependency marker, or a request parameter/body marker"
        )
        raise DIRegistrationError(msg)

    return (
        param_plans,
        handler_param_decls,
        handler_di_keys,
        has_di_params,
        has_di_context_param,
        has_async_di,
        has_gen_di,
    )


def _plan_handler_compilation(
    ctx: _ResolvedHandlerContext,
    *,
    sync_to_thread: bool | None = None,
) -> _CompiledHandlerPlan:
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
    guard_plans, guard_param_decls, guard_di_keys = _compile_guard_plans(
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
    ) = _compile_handler_param_plans(
        bindings,
        handler_name=ctx.handler_name,
        route_registry=route_registry,
        path_param_names=ctx.path_param_names,
    )

    if route_registry is None and (has_di_context_param or guards_need_di_context):
        route_registry = _build_default_route_registry()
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

    has_guard_async_di = False
    has_guard_gen_di = False
    if route_registry is not None:
        for key in guard_di_keys:
            plan = route_registry.get_plan(key)
            has_guard_async_di = has_guard_async_di or plan.is_subgraph_async or plan.requires_thread
            has_guard_gen_di = has_guard_gen_di or plan.is_subgraph_generator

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
    path_extractor = _compile_path_extractor(ctx.segments) if needs_path_params else None
    guard_path_extractor = (
        path_extractor if (guard_compiled_params is not None and guard_compiled_params.needs_path) else None
    )
    deferred_path_extractor = (
        path_extractor if (deferred_compiled_params is not None and deferred_compiled_params.needs_path) else None
    )
    seed_request = (
        route_registry is not None and Request in route_registry.providers and route_registry.providers[Request].is_seed
    )
    app_scope_index = bound_app_ctx.scope_index if bound_app_ctx is not None else None
    app_provider_keys = bound_app_ctx.registry.providers if bound_app_ctx is not None else None
    can_use_sync_fast = (
        not has_async_di
        and not has_gen_di
        and not has_guard_async_di
        and not has_guard_gen_di
        and not guard_di_keys
        and not has_di_context_param
        and not guards_need_di_context
        and (
            route_registry is None
            or all(
                _can_solve_subgraph_sync_fast(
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
    guards_need_req_scope = (
        guards_need_di_context
        or bool(guard_di_keys)
        or any(
            gp.is_security_guard
            or any(arg.kind in ("security_context", "principal", "di", "di_context") for arg in gp.args)
            for gp in guard_plans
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

    return _CompiledHandlerPlan(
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
        seed_request=seed_request,
        has_req_scope=has_req_scope,
        has_handler_scope=has_handler_scope,
        compiled_params=compiled_params,
        guard_compiled_params=guard_compiled_params,
        deferred_compiled_params=deferred_compiled_params,
        path_extractor=path_extractor,
        guard_path_extractor=guard_path_extractor,
        deferred_path_extractor=deferred_path_extractor,
    )


def _name_invoker[F: Callable[..., Any]](fn: F, name: str) -> F:
    """Assign the canonical invoker name to a specialized compiled closure."""
    fn.__name__ = name
    return fn


def _build_sync_arg_resolver(plan: _CompiledHandlerPlan) -> Callable[[Any], tuple[Any, ...]] | None:
    """Build a pre-compiled positional argument resolver for synchronous DI/parameter routes."""
    if plan.has_async_di or plan.has_gen_di:
        return None
    extract = _bind_param_extractor(plan.compiled_params, plan.path_extractor)
    registry = plan.route_registry
    app_ctx = plan.bound_app_ctx
    compiled_plans = plan.compiled_plans
    req_idx = plan.req_scope_index
    handler_idx = plan.handler_scope_index
    seed_req = plan.seed_request

    if (not plan.has_di_params and not plan.has_di_context_param) or registry is None:

        def _resolve_non_di(
            request: Request,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _extract: _ParamExtractor = extract,
            _app_ctx: DIContext | None = app_ctx,
        ) -> tuple[Any, ...]:
            return tuple(_assemble_sync_args(_plans, request, _extract(request), _app_ctx))

        return _name_invoker(_resolve_non_di, "_resolve_sync_args")

    if plan.can_use_sync_fast:

        def _resolve_fast(
            request: Request,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _extract: _ParamExtractor = extract,
            _reg: DIRegistry = registry,
            _app_ctx: DIContext | None = app_ctx,
            _req_idx: int | None = req_idx,
            _h_idx: int | None = handler_idx,
            _seed_req: bool = seed_req,
        ) -> tuple[Any, ...]:
            seeds: Mapping[DependencyKey, Any] = {Request: request} if _seed_req else _EMPTY_SEED_MAP
            return tuple(
                _assemble_sync_fast_args(_plans, request, _extract(request), _reg, _app_ctx, seeds, _req_idx, _h_idx)
            )

        return _name_invoker(_resolve_fast, "_resolve_sync_args")

    return _build_scoped_sync_arg_resolver(plan, extract, registry)


def _build_scoped_sync_arg_resolver(
    plan: _CompiledHandlerPlan,
    extract: _ParamExtractor,
    registry: DIRegistry,
) -> Callable[[Any], tuple[Any, ...]]:
    """Build a scoped DI argument resolver specialized by (has_req_scope, has_handler_scope)."""
    compiled_plans = plan.compiled_plans
    app_ctx = plan.bound_app_ctx
    req_idx = plan.req_scope_index
    handler_idx = plan.handler_scope_index
    seed_req = plan.seed_request

    if plan.has_req_scope and req_idx is not None:
        if plan.has_handler_scope and handler_idx is not None:

            def _resolve_req_handler(
                request: Request,
                _plans: tuple[_ParamPlan, ...] = compiled_plans,
                _extract: _ParamExtractor = extract,
                _reg: DIRegistry = registry,
                _app_ctx: DIContext | None = app_ctx,
                _req_idx: int = req_idx,
                _h_idx: int = handler_idx,
                _seed_req: bool = seed_req,
            ) -> tuple[Any, ...]:
                validated = _extract(request)
                seeds: Mapping[DependencyKey, Any] | None = {Request: request} if _seed_req else None
                with (
                    DIContext(
                        _reg,
                        "request",
                        parent=_app_ctx,
                        seeds=seeds,
                        request_params=validated,
                        scope_index=_req_idx,
                        allow_lazy_seeds=True,
                    ) as req_ctx,
                    DIContext(
                        _reg, "handler", parent=req_ctx, scope_index=_h_idx, allow_lazy_seeds=True
                    ) as handler_ctx,
                ):
                    return tuple(_assemble_sync_args(_plans, request, validated, handler_ctx))

            return _name_invoker(_resolve_req_handler, "_resolve_sync_args")

        def _resolve_req_only(
            request: Request,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _extract: _ParamExtractor = extract,
            _reg: DIRegistry = registry,
            _app_ctx: DIContext | None = app_ctx,
            _req_idx: int = req_idx,
            _seed_req: bool = seed_req,
        ) -> tuple[Any, ...]:
            validated = _extract(request)
            seeds: Mapping[DependencyKey, Any] | None = {Request: request} if _seed_req else None
            with DIContext(
                _reg,
                "request",
                parent=_app_ctx,
                seeds=seeds,
                request_params=validated,
                scope_index=_req_idx,
                allow_lazy_seeds=True,
            ) as req_ctx:
                return tuple(_assemble_sync_args(_plans, request, validated, req_ctx))

        return _name_invoker(_resolve_req_only, "_resolve_sync_args")

    if plan.has_handler_scope and handler_idx is not None:

        def _resolve_handler_only(
            request: Request,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _extract: _ParamExtractor = extract,
            _reg: DIRegistry = registry,
            _app_ctx: DIContext | None = app_ctx,
            _h_idx: int = handler_idx,
        ) -> tuple[Any, ...]:
            validated = _extract(request)
            with DIContext(
                _reg, "handler", parent=_app_ctx, request_params=validated, scope_index=_h_idx, allow_lazy_seeds=True
            ) as handler_ctx:
                return tuple(_assemble_sync_args(_plans, request, validated, handler_ctx))

        return _name_invoker(_resolve_handler_only, "_resolve_sync_args")

    def _resolve_unscoped(
        request: Request,
        _plans: tuple[_ParamPlan, ...] = compiled_plans,
        _extract: _ParamExtractor = extract,
        _app_ctx: DIContext | None = app_ctx,
    ) -> tuple[Any, ...]:
        return tuple(_assemble_sync_args(_plans, request, _extract(request), _app_ctx))

    return _name_invoker(_resolve_unscoped, "_resolve_sync_args")


def _build_async_no_di_flat_invoker(plan: _CompiledHandlerPlan) -> Callable[[Any], Any]:
    """Build a zero-branch invoker for unguarded async handlers with no DI dependencies."""
    handler = plan.handler
    compiled_plans = plan.compiled_plans
    app_ctx = plan.bound_app_ctx
    compiled_params = plan.compiled_params
    path_extractor = plan.path_extractor

    if compiled_params is None:

        def _invoke_no_params(
            request: Request,
            _h: Any = handler,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _app_ctx: DIContext | None = app_ctx,
        ) -> Any:
            return _h(*_assemble_sync_args(_plans, request, _EMPTY_VALIDATED_PARAMS, _app_ctx))

        return _name_invoker(_invoke_no_params, "_invoke_async_no_di_flat")

    extract = compiled_params.extract_and_validate
    if path_extractor is None:

        def _invoke_no_path(
            request: Request,
            _h: Any = handler,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _extract: Callable[..., dict[ParamKey, Any]] = extract,
            _app_ctx: DIContext | None = app_ctx,
        ) -> Any:
            return _h(*_assemble_sync_args(_plans, request, _extract(request), _app_ctx))

        return _name_invoker(_invoke_no_path, "_invoke_async_no_di_flat")

    def _invoke_with_path(
        request: Request,
        _h: Any = handler,
        _plans: tuple[_ParamPlan, ...] = compiled_plans,
        _extract: Callable[..., dict[ParamKey, Any]] = extract,
        _read_path: Callable[[Any], dict[str, Any]] = path_extractor,
        _app_ctx: DIContext | None = app_ctx,
    ) -> Any:
        return _h(*_assemble_sync_args(_plans, request, _extract(request, _read_path(request)), _app_ctx))

    return _name_invoker(_invoke_with_path, "_invoke_async_no_di_flat")


def _build_sync_fast_unguarded(plan: _CompiledHandlerPlan) -> Callable[[Any], Any]:
    """Build an unguarded pure-sync fast-path invoker with compile-time bound extractors."""
    handler = plan.handler
    compiled_plans = plan.compiled_plans
    app_ctx = plan.bound_app_ctx
    registry = plan.route_registry
    compiled_params = plan.compiled_params
    path_extractor = plan.path_extractor

    if not plan.has_di_params or registry is None:
        if compiled_params is None:

            def _invoke_no_params(
                request: Request,
                _h: Any = handler,
                _plans: tuple[_ParamPlan, ...] = compiled_plans,
                _app_ctx: DIContext | None = app_ctx,
            ) -> Any:
                return _h(*_assemble_sync_args(_plans, request, _EMPTY_VALIDATED_PARAMS, _app_ctx))

            return _name_invoker(_invoke_no_params, "_invoke_sync_fast")
        extract = compiled_params.extract_and_validate
        if path_extractor is None:

            def _invoke_no_path(
                request: Request,
                _h: Any = handler,
                _plans: tuple[_ParamPlan, ...] = compiled_plans,
                _extract: Callable[..., dict[ParamKey, Any]] = extract,
                _app_ctx: DIContext | None = app_ctx,
            ) -> Any:
                return _h(*_assemble_sync_args(_plans, request, _extract(request), _app_ctx))

            return _name_invoker(_invoke_no_path, "_invoke_sync_fast")

        def _invoke_with_path(
            request: Request,
            _h: Any = handler,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _extract: Callable[..., dict[ParamKey, Any]] = extract,
            _read_path: Callable[[Any], dict[str, Any]] = path_extractor,
            _app_ctx: DIContext | None = app_ctx,
        ) -> Any:
            return _h(*_assemble_sync_args(_plans, request, _extract(request, _read_path(request)), _app_ctx))

        return _name_invoker(_invoke_with_path, "_invoke_sync_fast")

    extract_validated = _bind_param_extractor(compiled_params, path_extractor)
    req_idx = plan.req_scope_index
    handler_idx = plan.handler_scope_index
    seed_req = plan.seed_request

    def _invoke_fast_di(
        request: Request,
        _h: Any = handler,
        _plans: tuple[_ParamPlan, ...] = compiled_plans,
        _extract: _ParamExtractor = extract_validated,
        _reg: DIRegistry = registry,
        _app_ctx: DIContext | None = app_ctx,
        _req_idx: int | None = req_idx,
        _h_idx: int | None = handler_idx,
        _seed_req: bool = seed_req,
    ) -> Any:
        seeds: Mapping[DependencyKey, Any] = {Request: request} if _seed_req else _EMPTY_SEED_MAP
        call_args = _assemble_sync_fast_args(
            _plans, request, _extract(request), _reg, _app_ctx, seeds, _req_idx, _h_idx
        )
        return _h(*call_args)

    return _name_invoker(_invoke_fast_di, "_invoke_sync_fast")


def _build_sync_fast_guarded(plan: _CompiledHandlerPlan) -> Callable[[Any], Any]:
    """Build a guarded pure-sync fast-path invoker with compile-time bound guard/deferred readers."""
    handler = plan.handler
    compiled_plans = plan.compiled_plans
    guards = plan.guard_plans
    app_ctx = plan.bound_app_ctx
    registry = plan.route_registry
    pre_guard, post_guard = _bind_guard_param_readers(
        plan.guard_compiled_params,
        plan.deferred_compiled_params,
        plan.guard_path_extractor,
        plan.deferred_path_extractor,
    )

    if not plan.has_di_params or registry is None:

        def _invoke_guarded_no_di(
            request: Request,
            _h: Any = handler,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _guards: tuple[_GuardPlan, ...] = guards,
            _app_ctx: DIContext | None = app_ctx,
            _pre: _PreGuardReader = pre_guard,
            _post: _PostGuardReader = post_guard,
        ) -> Any:
            validated, cached_path = _pre(request)
            _enforce_guards_sync(_guards, request, None, validated, _app_ctx)
            validated = _post(request, validated, cached_path, None)
            return _h(*_assemble_sync_args(_plans, request, validated, _app_ctx))

        return _name_invoker(_invoke_guarded_no_di, "_invoke_sync_fast")

    req_idx = plan.req_scope_index
    handler_idx = plan.handler_scope_index
    seed_req = plan.seed_request

    def _invoke_guarded_di(
        request: Request,
        _h: Any = handler,
        _plans: tuple[_ParamPlan, ...] = compiled_plans,
        _guards: tuple[_GuardPlan, ...] = guards,
        _reg: DIRegistry = registry,
        _app_ctx: DIContext | None = app_ctx,
        _req_idx: int | None = req_idx,
        _h_idx: int | None = handler_idx,
        _seed_req: bool = seed_req,
        _pre: _PreGuardReader = pre_guard,
        _post: _PostGuardReader = post_guard,
    ) -> Any:
        validated, cached_path = _pre(request)
        _enforce_guards_sync(_guards, request, None, validated, _app_ctx)
        validated = _post(request, validated, cached_path, None)
        seeds: Mapping[DependencyKey, Any] = {Request: request} if _seed_req else _EMPTY_SEED_MAP
        call_args = _assemble_sync_fast_args(_plans, request, validated, _reg, _app_ctx, seeds, _req_idx, _h_idx)
        return _h(*call_args)

    return _name_invoker(_invoke_guarded_di, "_invoke_sync_fast")


def _build_sync_fast_invoker(plan: _CompiledHandlerPlan) -> Callable[[Any], Any]:
    """Dispatch pure-sync fast-path invoker construction by guard presence."""
    if plan.guard_plans:
        return _build_sync_fast_guarded(plan)
    return _build_sync_fast_unguarded(plan)


def _build_sync_scoped_unguarded(plan: _CompiledHandlerPlan) -> Callable[[Any], Any]:
    """Build a specialized unguarded scoped sync invoker by (has_req_scope, has_handler_scope)."""
    handler = plan.handler
    compiled_plans = plan.compiled_plans
    app_ctx = plan.bound_app_ctx
    registry = plan.route_registry
    req_idx = plan.req_scope_index
    handler_idx = plan.handler_scope_index
    seed_req = plan.seed_request
    extract = _bind_param_extractor(plan.compiled_params, plan.path_extractor)

    if plan.has_req_scope and registry is not None and req_idx is not None:
        if plan.has_handler_scope and handler_idx is not None:

            def _invoke_req_handler(
                request: Request,
                _h: Any = handler,
                _plans: tuple[_ParamPlan, ...] = compiled_plans,
                _extract: _ParamExtractor = extract,
                _reg: DIRegistry = registry,
                _app_ctx: DIContext | None = app_ctx,
                _req_idx: int = req_idx,
                _h_idx: int = handler_idx,
                _seed_req: bool = seed_req,
            ) -> Any:
                validated = _extract(request)
                seeds: Mapping[DependencyKey, Any] | None = {Request: request} if _seed_req else None
                with (
                    DIContext(
                        _reg,
                        "request",
                        parent=_app_ctx,
                        seeds=seeds,
                        request_params=validated,
                        scope_index=_req_idx,
                        allow_lazy_seeds=True,
                    ) as req_ctx,
                    DIContext(
                        _reg, "handler", parent=req_ctx, scope_index=_h_idx, allow_lazy_seeds=True
                    ) as handler_ctx,
                ):
                    return _h(*_assemble_sync_args(_plans, request, validated, handler_ctx))

            return _name_invoker(_invoke_req_handler, "_invoke_sync_scoped")

        def _invoke_req_only(
            request: Request,
            _h: Any = handler,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _extract: _ParamExtractor = extract,
            _reg: DIRegistry = registry,
            _app_ctx: DIContext | None = app_ctx,
            _req_idx: int = req_idx,
            _seed_req: bool = seed_req,
        ) -> Any:
            validated = _extract(request)
            seeds: Mapping[DependencyKey, Any] | None = {Request: request} if _seed_req else None
            with DIContext(
                _reg,
                "request",
                parent=_app_ctx,
                seeds=seeds,
                request_params=validated,
                scope_index=_req_idx,
                allow_lazy_seeds=True,
            ) as req_ctx:
                return _h(*_assemble_sync_args(_plans, request, validated, req_ctx))

        return _name_invoker(_invoke_req_only, "_invoke_sync_scoped")

    if plan.has_handler_scope and registry is not None and handler_idx is not None:

        def _invoke_handler_only(
            request: Request,
            _h: Any = handler,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _extract: _ParamExtractor = extract,
            _reg: DIRegistry = registry,
            _app_ctx: DIContext | None = app_ctx,
            _h_idx: int = handler_idx,
        ) -> Any:
            validated = _extract(request)
            with DIContext(
                _reg, "handler", parent=_app_ctx, request_params=validated, scope_index=_h_idx, allow_lazy_seeds=True
            ) as handler_ctx:
                return _h(*_assemble_sync_args(_plans, request, validated, handler_ctx))

        return _name_invoker(_invoke_handler_only, "_invoke_sync_scoped")

    def _invoke_unscoped(
        request: Request,
        _h: Any = handler,
        _plans: tuple[_ParamPlan, ...] = compiled_plans,
        _extract: _ParamExtractor = extract,
        _app_ctx: DIContext | None = app_ctx,
    ) -> Any:
        return _h(*_assemble_sync_args(_plans, request, _extract(request), _app_ctx))

    return _name_invoker(_invoke_unscoped, "_invoke_sync_scoped")


def _build_sync_scoped_guarded_req(
    plan: _CompiledHandlerPlan,
    registry: DIRegistry,
    req_idx: int,
    pre_guard: _PreGuardReader,
    post_guard: _PostGuardReader,
) -> Callable[[Any], Any]:
    """Build a guarded request-scoped sync invoker specialized by has_handler_scope."""
    handler = plan.handler
    compiled_plans = plan.compiled_plans
    guards = plan.guard_plans
    app_ctx = plan.bound_app_ctx
    handler_idx = plan.handler_scope_index
    seed_req = plan.seed_request

    if plan.has_handler_scope and handler_idx is not None:

        def _invoke_req_handler(
            request: Request,
            _h: Any = handler,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _guards: tuple[_GuardPlan, ...] = guards,
            _reg: DIRegistry = registry,
            _app_ctx: DIContext | None = app_ctx,
            _req_idx: int = req_idx,
            _h_idx: int = handler_idx,
            _seed_req: bool = seed_req,
            _pre: _PreGuardReader = pre_guard,
            _post: _PostGuardReader = post_guard,
        ) -> Any:
            validated, cached_path = _pre(request)
            seeds: Mapping[DependencyKey, Any] | None = {Request: request} if _seed_req else None
            with DIContext(
                _reg,
                "request",
                parent=_app_ctx,
                seeds=seeds,
                request_params=validated,
                scope_index=_req_idx,
                allow_lazy_seeds=True,
            ) as req_ctx:
                _enforce_guards_sync(_guards, request, req_ctx, validated, _app_ctx)
                validated = _post(request, validated, cached_path, req_ctx)
                with DIContext(
                    _reg, "handler", parent=req_ctx, scope_index=_h_idx, allow_lazy_seeds=True
                ) as handler_ctx:
                    return _h(*_assemble_sync_args(_plans, request, validated, handler_ctx))

        return _name_invoker(_invoke_req_handler, "_invoke_sync_scoped")

    if plan.guard_compiled_params is None and plan.deferred_compiled_params is None:

        def _invoke_req_no_params(
            request: Request,
            _h: Any = handler,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _guards: tuple[_GuardPlan, ...] = guards,
            _reg: DIRegistry = registry,
            _app_ctx: DIContext | None = app_ctx,
            _req_idx: int = req_idx,
            _seed_req: bool = seed_req,
        ) -> Any:
            seeds: Mapping[DependencyKey, Any] | None = {Request: request} if _seed_req else None
            with DIContext(
                _reg,
                "request",
                parent=_app_ctx,
                seeds=seeds,
                request_params=_EMPTY_VALIDATED_PARAMS,
                scope_index=_req_idx,
                allow_lazy_seeds=True,
            ) as req_ctx:
                _enforce_guards_sync(_guards, request, req_ctx, _EMPTY_VALIDATED_PARAMS, _app_ctx)
                return _h(*_assemble_sync_args(_plans, request, _EMPTY_VALIDATED_PARAMS, req_ctx))

        return _name_invoker(_invoke_req_no_params, "_invoke_sync_scoped")

    def _invoke_req_only(
        request: Request,
        _h: Any = handler,
        _plans: tuple[_ParamPlan, ...] = compiled_plans,
        _guards: tuple[_GuardPlan, ...] = guards,
        _reg: DIRegistry = registry,
        _app_ctx: DIContext | None = app_ctx,
        _req_idx: int = req_idx,
        _seed_req: bool = seed_req,
        _pre: _PreGuardReader = pre_guard,
        _post: _PostGuardReader = post_guard,
    ) -> Any:
        validated, cached_path = _pre(request)
        seeds: Mapping[DependencyKey, Any] | None = {Request: request} if _seed_req else None
        with DIContext(
            _reg,
            "request",
            parent=_app_ctx,
            seeds=seeds,
            request_params=validated,
            scope_index=_req_idx,
            allow_lazy_seeds=True,
        ) as req_ctx:
            _enforce_guards_sync(_guards, request, req_ctx, validated, _app_ctx)
            validated = _post(request, validated, cached_path, req_ctx)
            return _h(*_assemble_sync_args(_plans, request, validated, req_ctx))

    return _name_invoker(_invoke_req_only, "_invoke_sync_scoped")


def _build_sync_scoped_guarded(plan: _CompiledHandlerPlan) -> Callable[[Any], Any]:
    """Build a specialized guarded scoped sync invoker by (has_req_scope, has_handler_scope)."""
    registry = plan.route_registry
    req_idx = plan.req_scope_index
    pre_guard, post_guard = _bind_guard_param_readers(
        plan.guard_compiled_params,
        plan.deferred_compiled_params,
        plan.guard_path_extractor,
        plan.deferred_path_extractor,
    )
    if plan.has_req_scope and registry is not None and req_idx is not None:
        return _build_sync_scoped_guarded_req(plan, registry, req_idx, pre_guard, post_guard)

    handler = plan.handler
    compiled_plans = plan.compiled_plans
    guards = plan.guard_plans
    app_ctx = plan.bound_app_ctx
    handler_idx = plan.handler_scope_index
    guard_fallback_ctx = app_ctx if registry is not None else None

    if plan.has_handler_scope and registry is not None and handler_idx is not None:

        def _invoke_handler_only(
            request: Request,
            _h: Any = handler,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _guards: tuple[_GuardPlan, ...] = guards,
            _reg: DIRegistry = registry,
            _app_ctx: DIContext | None = app_ctx,
            _guard_ctx: DIContext | None = guard_fallback_ctx,
            _h_idx: int = handler_idx,
            _pre: _PreGuardReader = pre_guard,
            _post: _PostGuardReader = post_guard,
        ) -> Any:
            validated, cached_path = _pre(request)
            _enforce_guards_sync(_guards, request, _guard_ctx, validated, _app_ctx)
            validated = _post(request, validated, cached_path, None)
            with DIContext(
                _reg, "handler", parent=_app_ctx, request_params=validated, scope_index=_h_idx, allow_lazy_seeds=True
            ) as handler_ctx:
                return _h(*_assemble_sync_args(_plans, request, validated, handler_ctx))

        return _name_invoker(_invoke_handler_only, "_invoke_sync_scoped")

    def _invoke_unscoped(
        request: Request,
        _h: Any = handler,
        _plans: tuple[_ParamPlan, ...] = compiled_plans,
        _guards: tuple[_GuardPlan, ...] = guards,
        _app_ctx: DIContext | None = app_ctx,
        _guard_ctx: DIContext | None = guard_fallback_ctx,
        _pre: _PreGuardReader = pre_guard,
        _post: _PostGuardReader = post_guard,
    ) -> Any:
        validated, cached_path = _pre(request)
        _enforce_guards_sync(_guards, request, _guard_ctx, validated, _app_ctx)
        validated = _post(request, validated, cached_path, None)
        return _h(*_assemble_sync_args(_plans, request, validated, _app_ctx))

    return _name_invoker(_invoke_unscoped, "_invoke_sync_scoped")


def _build_sync_scoped_invoker(plan: _CompiledHandlerPlan) -> Callable[[Any], Any]:
    """Dispatch scoped synchronous invoker construction by (has_guards, has_req_scope, has_handler_scope)."""
    if plan.guard_plans:
        return _build_sync_scoped_guarded(plan)
    return _build_sync_scoped_unguarded(plan)


def _build_async_scoped_unguarded(plan: _CompiledHandlerPlan) -> Callable[[Any], Any]:
    """Build a specialized unguarded async invoker by (has_req_scope, has_handler_scope)."""
    handler = plan.handler
    handler_is_async = plan.handler_is_async
    compiled_plans = plan.compiled_plans
    app_ctx = plan.bound_app_ctx
    registry = plan.route_registry
    req_idx = plan.req_scope_index
    handler_idx = plan.handler_scope_index
    seed_req = plan.seed_request
    extract = _bind_param_extractor(plan.compiled_params, plan.path_extractor)

    if plan.has_req_scope and registry is not None and req_idx is not None:
        if plan.has_handler_scope and handler_idx is not None:

            async def _invoke_req_handler(
                request: Request,
                _h: Any = handler,
                _h_is_async: bool = handler_is_async,
                _plans: tuple[_ParamPlan, ...] = compiled_plans,
                _extract: _ParamExtractor = extract,
                _reg: DIRegistry = registry,
                _app_ctx: DIContext | None = app_ctx,
                _req_idx: int = req_idx,
                _h_idx: int = handler_idx,
                _seed_req: bool = seed_req,
            ) -> Any:
                validated = _extract(request)
                seeds: Mapping[DependencyKey, Any] | None = {Request: request} if _seed_req else None
                async with (
                    DIContext(
                        _reg,
                        "request",
                        parent=_app_ctx,
                        seeds=seeds,
                        request_params=validated,
                        scope_index=_req_idx,
                        allow_lazy_seeds=True,
                    ) as req_ctx,
                    DIContext(
                        _reg, "handler", parent=req_ctx, scope_index=_h_idx, allow_lazy_seeds=True
                    ) as handler_ctx,
                ):
                    result = _h(*(await _assemble_async_args(_plans, request, validated, handler_ctx)))
                    return await result if _h_is_async or inspect.isawaitable(result) else result

            return _name_invoker(_invoke_req_handler, "_invoke_compiled_async")

        async def _invoke_req_only(
            request: Request,
            _h: Any = handler,
            _h_is_async: bool = handler_is_async,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _extract: _ParamExtractor = extract,
            _reg: DIRegistry = registry,
            _app_ctx: DIContext | None = app_ctx,
            _req_idx: int = req_idx,
            _seed_req: bool = seed_req,
        ) -> Any:
            validated = _extract(request)
            seeds: Mapping[DependencyKey, Any] | None = {Request: request} if _seed_req else None
            async with DIContext(
                _reg,
                "request",
                parent=_app_ctx,
                seeds=seeds,
                request_params=validated,
                scope_index=_req_idx,
                allow_lazy_seeds=True,
            ) as req_ctx:
                result = _h(*(await _assemble_async_args(_plans, request, validated, req_ctx)))
                return await result if _h_is_async or inspect.isawaitable(result) else result

        return _name_invoker(_invoke_req_only, "_invoke_compiled_async")

    if plan.has_handler_scope and registry is not None and handler_idx is not None:

        async def _invoke_handler_only(
            request: Request,
            _h: Any = handler,
            _h_is_async: bool = handler_is_async,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _extract: _ParamExtractor = extract,
            _reg: DIRegistry = registry,
            _app_ctx: DIContext | None = app_ctx,
            _h_idx: int = handler_idx,
        ) -> Any:
            validated = _extract(request)
            async with DIContext(
                _reg, "handler", parent=_app_ctx, request_params=validated, scope_index=_h_idx, allow_lazy_seeds=True
            ) as handler_ctx:
                result = _h(*(await _assemble_async_args(_plans, request, validated, handler_ctx)))
                return await result if _h_is_async or inspect.isawaitable(result) else result

        return _name_invoker(_invoke_handler_only, "_invoke_compiled_async")

    use_async_assemble = plan.has_di_params and app_ctx is not None

    async def _invoke_unscoped(
        request: Request,
        _h: Any = handler,
        _h_is_async: bool = handler_is_async,
        _plans: tuple[_ParamPlan, ...] = compiled_plans,
        _extract: _ParamExtractor = extract,
        _app_ctx: DIContext | None = app_ctx,
        _use_async_di: bool = use_async_assemble,
    ) -> Any:
        validated = _extract(request)
        call_args = (
            await _assemble_async_args(_plans, request, validated, _app_ctx)
            if _use_async_di
            else _assemble_sync_args(_plans, request, validated, _app_ctx)
        )
        result = _h(*call_args)
        return await result if _h_is_async or inspect.isawaitable(result) else result

    return _name_invoker(_invoke_unscoped, "_invoke_compiled_async")


def _build_async_scoped_guarded_req(
    plan: _CompiledHandlerPlan,
    registry: DIRegistry,
    req_idx: int,
    pre_guard: _PreGuardReader,
    post_guard: _PostGuardReader,
) -> Callable[[Any], Any]:
    """Build a guarded request-scoped async invoker specialized by has_handler_scope."""
    handler = plan.handler
    handler_is_async = plan.handler_is_async
    compiled_plans = plan.compiled_plans
    guards = plan.guard_plans
    app_ctx = plan.bound_app_ctx
    handler_idx = plan.handler_scope_index
    seed_req = plan.seed_request

    if plan.has_handler_scope and handler_idx is not None:

        async def _invoke_req_handler(
            request: Request,
            _h: Any = handler,
            _h_is_async: bool = handler_is_async,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _guards: tuple[_GuardPlan, ...] = guards,
            _reg: DIRegistry = registry,
            _app_ctx: DIContext | None = app_ctx,
            _req_idx: int = req_idx,
            _h_idx: int = handler_idx,
            _seed_req: bool = seed_req,
            _pre: _PreGuardReader = pre_guard,
            _post: _PostGuardReader = post_guard,
        ) -> Any:
            validated, cached_path = _pre(request)
            seeds: Mapping[DependencyKey, Any] | None = {Request: request} if _seed_req else None
            async with DIContext(
                _reg,
                "request",
                parent=_app_ctx,
                seeds=seeds,
                request_params=validated,
                scope_index=_req_idx,
                allow_lazy_seeds=True,
            ) as req_ctx:
                await _enforce_guards_async(_guards, request, req_ctx, validated, _app_ctx)
                validated = _post(request, validated, cached_path, req_ctx)
                async with DIContext(
                    _reg, "handler", parent=req_ctx, scope_index=_h_idx, allow_lazy_seeds=True
                ) as handler_ctx:
                    result = _h(*(await _assemble_async_args(_plans, request, validated, handler_ctx)))
                    return await result if _h_is_async or inspect.isawaitable(result) else result

        return _name_invoker(_invoke_req_handler, "_invoke_compiled_async")

    async def _invoke_req_only(
        request: Request,
        _h: Any = handler,
        _h_is_async: bool = handler_is_async,
        _plans: tuple[_ParamPlan, ...] = compiled_plans,
        _guards: tuple[_GuardPlan, ...] = guards,
        _reg: DIRegistry = registry,
        _app_ctx: DIContext | None = app_ctx,
        _req_idx: int = req_idx,
        _seed_req: bool = seed_req,
        _pre: _PreGuardReader = pre_guard,
        _post: _PostGuardReader = post_guard,
    ) -> Any:
        validated, cached_path = _pre(request)
        seeds: Mapping[DependencyKey, Any] | None = {Request: request} if _seed_req else None
        async with DIContext(
            _reg,
            "request",
            parent=_app_ctx,
            seeds=seeds,
            request_params=validated,
            scope_index=_req_idx,
            allow_lazy_seeds=True,
        ) as req_ctx:
            await _enforce_guards_async(_guards, request, req_ctx, validated, _app_ctx)
            validated = _post(request, validated, cached_path, req_ctx)
            result = _h(*(await _assemble_async_args(_plans, request, validated, req_ctx)))
            return await result if _h_is_async or inspect.isawaitable(result) else result

    return _name_invoker(_invoke_req_only, "_invoke_compiled_async")


def _build_async_scoped_guarded(plan: _CompiledHandlerPlan) -> Callable[[Any], Any]:
    """Build a specialized guarded async invoker by (has_req_scope, has_handler_scope)."""
    registry = plan.route_registry
    req_idx = plan.req_scope_index
    pre_guard, post_guard = _bind_guard_param_readers(
        plan.guard_compiled_params,
        plan.deferred_compiled_params,
        plan.guard_path_extractor,
        plan.deferred_path_extractor,
    )
    if plan.has_req_scope and registry is not None and req_idx is not None:
        return _build_async_scoped_guarded_req(plan, registry, req_idx, pre_guard, post_guard)

    handler = plan.handler
    handler_is_async = plan.handler_is_async
    compiled_plans = plan.compiled_plans
    guards = plan.guard_plans
    app_ctx = plan.bound_app_ctx
    handler_idx = plan.handler_scope_index
    guard_fallback_ctx = app_ctx if registry is not None else None

    if plan.has_handler_scope and registry is not None and handler_idx is not None:

        async def _invoke_handler_only(
            request: Request,
            _h: Any = handler,
            _h_is_async: bool = handler_is_async,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _guards: tuple[_GuardPlan, ...] = guards,
            _reg: DIRegistry = registry,
            _app_ctx: DIContext | None = app_ctx,
            _guard_ctx: DIContext | None = guard_fallback_ctx,
            _h_idx: int = handler_idx,
            _pre: _PreGuardReader = pre_guard,
            _post: _PostGuardReader = post_guard,
        ) -> Any:
            validated, cached_path = _pre(request)
            await _enforce_guards_async(_guards, request, _guard_ctx, validated, _app_ctx)
            validated = _post(request, validated, cached_path, None)
            async with DIContext(
                _reg, "handler", parent=_app_ctx, request_params=validated, scope_index=_h_idx, allow_lazy_seeds=True
            ) as handler_ctx:
                result = _h(*(await _assemble_async_args(_plans, request, validated, handler_ctx)))
                return await result if _h_is_async or inspect.isawaitable(result) else result

        return _name_invoker(_invoke_handler_only, "_invoke_compiled_async")

    if (
        plan.guard_compiled_params is None
        and plan.deferred_compiled_params is None
        and not compiled_plans
        and handler_is_async
    ):

        async def _invoke_unscoped_no_params(
            request: Request,
            _h: Any = handler,
            _guards: tuple[_GuardPlan, ...] = guards,
            _app_ctx: DIContext | None = app_ctx,
            _guard_ctx: DIContext | None = guard_fallback_ctx,
        ) -> Any:
            await _enforce_guards_async(_guards, request, _guard_ctx, _EMPTY_VALIDATED_PARAMS, _app_ctx)
            return await _h()

        return _name_invoker(_invoke_unscoped_no_params, "_invoke_compiled_async")

    use_async_assemble = plan.has_di_params and app_ctx is not None

    async def _invoke_unscoped(
        request: Request,
        _h: Any = handler,
        _h_is_async: bool = handler_is_async,
        _plans: tuple[_ParamPlan, ...] = compiled_plans,
        _guards: tuple[_GuardPlan, ...] = guards,
        _app_ctx: DIContext | None = app_ctx,
        _guard_ctx: DIContext | None = guard_fallback_ctx,
        _use_async_di: bool = use_async_assemble,
        _pre: _PreGuardReader = pre_guard,
        _post: _PostGuardReader = post_guard,
    ) -> Any:
        validated, cached_path = _pre(request)
        await _enforce_guards_async(_guards, request, _guard_ctx, validated, _app_ctx)
        validated = _post(request, validated, cached_path, None)
        call_args = (
            await _assemble_async_args(_plans, request, validated, _app_ctx)
            if _use_async_di
            else _assemble_sync_args(_plans, request, validated, _app_ctx)
        )
        result = _h(*call_args)
        return await result if _h_is_async or inspect.isawaitable(result) else result

    return _name_invoker(_invoke_unscoped, "_invoke_compiled_async")


def _build_compiled_async_invoker(plan: _CompiledHandlerPlan) -> Callable[[Any], Any]:
    """Dispatch compiled async invoker construction by (has_guards, has_req_scope, has_handler_scope)."""
    if plan.guard_plans:
        return _build_async_scoped_guarded(plan)
    return _build_async_scoped_unguarded(plan)


def _compile_handler_spec_core(
    handler: Callable[..., Any],
    *,
    sync_to_thread: bool | None = None,
    route: Route | None = None,
    di_registry: DIRegistry | None = None,
    app_di_context: DIContext | None = None,
) -> HandlerSpec:
    """Compile the core parameter, DI, and guard execution spec prior to optional protocol wrappers."""
    resolved = _resolve_handler_context(
        handler,
        route=route,
        di_registry=di_registry,
        app_di_context=app_di_context,
    )
    plan = _plan_handler_compilation(resolved, sync_to_thread=sync_to_thread)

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
            arg_resolver=lambda _req: (),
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
            arg_resolver=lambda req: (req,),
        )

    arg_resolver = _build_sync_arg_resolver(plan)

    if plan.handler_is_async and not plan.has_di_params and not plan.has_di_context_param and not plan.guard_plans:
        invoker = _build_async_no_di_flat_invoker(plan)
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
        arg_resolver=arg_resolver,
    )


def compile_handler_table(
    handlers: Mapping[int, Callable[..., Any]],
    *,
    exception_context: ExceptionDispatchContext | None = None,
) -> dict[int, HandlerSpec]:
    """Pre-compile dispatch specs for all registered handler callables, optionally pre-merging exception context."""
    compiled = {hid: (fn if isinstance(fn, HandlerSpec) else compile_handler_spec(fn)) for hid, fn in handlers.items()}
    if exception_context is None:
        return compiled
    return {
        hid: msgspec.structs.replace(
            spec,
            exception_context=(
                exception_context
                if spec.exception_context is None
                else exception_context.merge_route(spec.exception_context)
            ),
        )
        for hid, spec in compiled.items()
    }


def _has_custom_not_found(ctx: ExceptionDispatchContext) -> bool:
    """Return True when unmatched requests need the exception policy instead of the raw 404 fast path."""
    return (
        bool(ctx.before_send)
        or bool(ctx.after_exception)
        or get_exception_handler(ctx.exception_handlers, _SYNTHETIC_NOT_FOUND) is not None
    )


def _materialize_response(raw: Any, request_id: int, status_code: int) -> Response:
    """Turn a handler return value into a Response carrying the headers the raw fast path would send."""
    if isinstance(raw, (*_RAW_BUFFER_TYPES, str, Response)) or _is_potential_special_return(raw):
        return _coerce_response(raw, request_id, status_code=status_code)
    return Response(
        status=status_code,
        body=encode_json_bytes(raw),
        headers=[("content-type", "application/json")],
        request_id=request_id,
    )


def _run_before_send_sync(response: Any, request: Request | _AsyncErrorStub, ctx: ExceptionDispatchContext) -> Any:
    """Run before_send hooks on a successful response, routing hook failures through the exception policy."""
    try:
        return apply_before_send_sync(response, request, ctx.before_send)
    except Exception as exc:
        return handle_exception_sync(
            exc,
            request,
            ctx,
            coerce_response=_coerce_response,
            run_before_send=False,
        )


async def _run_before_send_async(
    response: Any,
    request: Request | _AsyncErrorStub,
    ctx: ExceptionDispatchContext,
) -> Any:
    """Await before_send hooks on a successful response, routing hook failures through the exception policy."""
    try:
        return await apply_before_send_async(response, request, ctx.before_send)
    except Exception as exc:
        return await handle_exception_async(
            exc,
            request,
            ctx,
            coerce_response=_coerce_response,
            run_before_send=False,
        )


async def _submit_before_send_async(
    response: Any,
    request: Request | _AsyncErrorStub,
    ctx: ExceptionDispatchContext,
    submit: Callable[[Any], None],
) -> None:
    """Await before_send hooks and submit the resulting response."""
    submit(await _run_before_send_async(response, request, ctx))


def _submit_with_before_send(
    raw: Any,
    request: Request | _AsyncErrorStub,
    request_id: int,
    status_code: int,
    ctx: ExceptionDispatchContext,
    submit: Callable[[Any], None],
    scheduler: EventLoopPool | None,
) -> None:
    """Materialize a successful response, run before_send inline or on the scheduler, and submit it."""
    response = _materialize_response(raw, request_id, status_code)
    if ctx.has_async_before_send and scheduler is not None:
        _schedule_coros(scheduler, [_submit_before_send_async(response, request, ctx, submit)])
        return
    submit(_run_before_send_sync(response, request, ctx))


async def _submit_exception_async(
    exc: Exception,
    request: Request | _AsyncErrorStub,
    ctx: ExceptionDispatchContext,
    submit: Callable[[Any], None],
) -> None:
    """Resolve an exception through the async exception policy and submit the resulting response."""
    submit(await handle_exception_async(exc, request, ctx, coerce_response=_coerce_response))


def _submit_exception(
    exc: Exception,
    request: Request | _AsyncErrorStub,
    ctx: ExceptionDispatchContext,
    submit: Callable[[Any], None],
    scheduler: EventLoopPool | None,
) -> None:
    """Submit the policy response for an exception, scheduling async handlers and hooks when configured."""
    if ctx.has_async_exception_hooks and scheduler is not None:
        _schedule_coros(scheduler, [_submit_exception_async(exc, request, ctx, submit)])
        return
    submit(handle_exception_sync(exc, request, ctx, coerce_response=_coerce_response))


async def _guard_native_coro(
    coro: Any,
    stub: _AsyncErrorStub,
    ctx: ExceptionDispatchContext,
) -> Any:
    """Await a native-batch handler coroutine, converting exceptions into policy responses."""
    try:
        return await coro
    except Exception as exc:
        return await handle_exception_async(exc, stub, ctx)


def _coerce_response(raw: Any, request_id: int, *, status_code: int = 200) -> Response:
    """Turn a handler return value into a Response object."""
    if isinstance(raw, Response):
        if raw.request_id == 0:
            raw.request_id = request_id
        return raw
    if isinstance(raw, bytes):
        body = raw
    elif isinstance(raw, bytearray | memoryview):
        return Response.from_buffer(status_code, raw, None, request_id)
    elif isinstance(raw, str):
        body = raw.encode("utf-8")
    else:
        unary_tuple = _extract_unary_tuple_response(raw)
        if unary_tuple is not None:
            tup_status, tup_headers, tup_body = unary_tuple
            return Response(
                status=tup_status,
                body=tup_body,
                headers=tup_headers or None,
                request_id=request_id,
            )
        stream_match = _extract_streaming_response(raw, default_status=status_code)
        if stream_match is not None:
            st_status, st_byte_headers, st_body = stream_match
            str_headers = _to_str_header_pairs(st_byte_headers)
            if isinstance(st_body, AsyncIterable):
                collected = asyncio.run(_collect_async_stream_bytes(st_body))
            else:
                collected = _collect_sync_stream_bytes(st_body)
            return Response(
                status=st_status,
                body=collected,
                headers=str_headers or None,
                request_id=request_id,
            )
        special = serialize_fastpath_special_result(raw, default_status=status_code)
        if special is not None:
            sp_status, sp_headers, sp_body = special
            sp_str_headers = _to_str_header_pairs(list(sp_headers)) if sp_headers else None
            if isinstance(sp_body, memoryview):
                return Response.from_buffer(sp_status, sp_body, sp_str_headers, request_id)
            return Response(status=sp_status, body=sp_body, headers=sp_str_headers, request_id=request_id)
        body = encode_json_bytes(raw)
    return Response(status=status_code, body=body, request_id=request_id)


def _direct_submit_status(raw: Any, default_status: int) -> int:
    """Resolve the HTTP status code for a streaming, Arrow, storage, or tuple direct-submit response."""
    if isinstance(raw, tuple) and len(raw) >= 2 and isinstance(raw[0], int):
        return raw[0]
    for attr in ("status_code", "status"):
        val = getattr(raw, attr, None)
        if isinstance(val, int):
            return val
    return default_status


def _notify_direct_submit(ctx: ExceptionDispatchContext, request: Request | _AsyncErrorStub, status_code: int) -> None:
    """Notify before_send hooks that opt into direct-submit completion cleanup."""
    for hook in ctx.before_send:
        on_direct = getattr(hook, "on_direct_submit", None)
        if on_direct is not None:
            with contextlib.suppress(Exception):
                on_direct(request, status_code)


async def _await_with_completion(coro: Coroutine[Any, Any, Any], on_complete: Callable[[], None]) -> None:
    """Await a streaming response coroutine and invoke ``on_complete`` when it finishes."""
    try:
        await coro
    finally:
        on_complete()


def _submit_coerced(
    raw: Any,
    request_id: int,
    submit: Callable[[Any], None],
    submit_raw: Callable[..., None] | None = None,
    *,
    status_code: int = 200,
    scheduler: EventLoopPool | None = None,
    stream_submitter: Callable[..., None] | None = None,
    on_complete: Callable[[], None] | None = None,
) -> None:
    """Submit a handler response using raw fastpath, progressive stream frames, or Py<Response> fallback."""
    if submit_raw is not None:
        if isinstance(raw, _RAW_BUFFER_TYPES):
            submit_raw(request_id, status_code, raw)
            if on_complete is not None:
                on_complete()
            return
        if isinstance(raw, str):
            submit_raw(request_id, status_code, raw.encode("utf-8"))
            if on_complete is not None:
                on_complete()
            return
    if isinstance(raw, Response):
        if raw.request_id == 0:
            raw.request_id = request_id
        submit(raw)
        if on_complete is not None:
            on_complete()
        return

    special_outcome = _dispatch_special_return(
        raw,
        request_id,
        submit,
        status_code=status_code,
        stream_submitter=stream_submitter,
    )
    if special_outcome is True:
        if on_complete is not None:
            on_complete()
        return
    if inspect.iscoroutine(special_outcome):
        target_coro = (
            _await_with_completion(special_outcome, on_complete) if on_complete is not None else special_outcome
        )
        if scheduler is not None:
            _schedule_coros(scheduler, [target_coro])
            return
        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            asyncio.run(target_coro)
            return
        spawn_loop_task(running_loop, target_coro)
        return

    if submit_raw is not None:
        submit_raw(request_id, status_code, encode_json_bytes(raw), _JSON_CONTENT_TYPE_COMPACT)
        if on_complete is not None:
            on_complete()
        return

    submit(_coerce_response(raw, request_id, status_code=status_code))
    if on_complete is not None:
        on_complete()


async def _await_async_item(
    coro: Coroutine[Any, Any, Any],
    request_id: int,
    err_target: Request | _AsyncErrorStub,
    active_submit: Callable[[Any], None],
    active_submit_raw: Callable[..., None] | None,
    status_code: int = 200,
    stream_submitter: Callable[..., None] | None = None,
    exception_context: ExceptionDispatchContext | None = None,
) -> None:
    """Await a pre-invoked handler coroutine and submit its response or policy error response."""
    ctx = exception_context if exception_context is not None else _DEFAULT_EXCEPTION_CONTEXT
    try:
        raw = await coro
        if ctx.before_send and _runs_before_send(raw):
            response = _materialize_response(raw, request_id, status_code)
            active_submit(await _run_before_send_async(response, err_target, ctx))
            return
        if active_submit_raw is not None:
            if isinstance(raw, _RAW_BUFFER_TYPES):
                active_submit_raw(request_id, status_code, raw)
                return
            if isinstance(raw, str):
                active_submit_raw(request_id, status_code, raw.encode("utf-8"))
                return
        if isinstance(raw, Response):
            if raw.request_id == 0:
                raw.request_id = request_id
            active_submit(raw)
            return
        special_outcome = _dispatch_special_return(
            raw,
            request_id,
            active_submit,
            status_code=status_code,
            stream_submitter=stream_submitter,
        )
        if special_outcome is True:
            if ctx.before_send:
                _notify_direct_submit(ctx, err_target, _direct_submit_status(raw, status_code))
            return
        if inspect.iscoroutine(special_outcome):
            try:
                await special_outcome
            finally:
                if ctx.before_send:
                    _notify_direct_submit(ctx, err_target, _direct_submit_status(raw, status_code))
            return
        if active_submit_raw is not None:
            active_submit_raw(request_id, status_code, encode_json_bytes(raw), _JSON_CONTENT_TYPE_COMPACT)
            if ctx.before_send:
                _notify_direct_submit(ctx, err_target, status_code)
            return
        active_submit(_coerce_response(raw, request_id, status_code=status_code))
        if ctx.before_send:
            _notify_direct_submit(ctx, err_target, _direct_submit_status(raw, status_code))
    except Exception as exc:
        active_submit(await handle_exception_async(exc, err_target, ctx, coerce_response=_coerce_response))


class BatchDispatchPlan(msgspec.Struct, frozen=True, gc=False):
    """Result of partitioning a batch into dispatch groups."""

    sync_native: list[tuple[int, Request, HandlerSpec]] = msgspec.field(default_factory=list)
    """Inline synchronous native handlers `(batch_index, request, spec)`."""
    sync_thread: list[tuple[int, Request, HandlerSpec]] = msgspec.field(default_factory=list)
    """Thread-pool offloaded synchronous handlers `(batch_index, request, spec)`."""
    async_native: list[tuple[int, Request, HandlerSpec]] = msgspec.field(default_factory=list)
    """Asynchronous native coroutine handlers `(batch_index, request, spec)`."""
    mounts: dict[str, list[tuple[int, Request]]] = msgspec.field(default_factory=dict)
    """Mounted ASGI/RSGI/WSGI sub-application requests keyed by mount path prefix."""
    unmatched: list[tuple[int, Request]] = msgspec.field(default_factory=list)
    """Requests with no matching route or mount `(batch_index, request)`."""


def partition_batch(
    batch: RequestBatch | Sequence[Request],
    handlers: Mapping[int, HandlerSpec],
    mount_runners: Sequence[tuple[str, Any, str]],
) -> BatchDispatchPlan:
    """Classify each request in a batch into sync, threaded sync, async, mount, or unmatched groups."""
    plan = BatchDispatchPlan()
    sync_native = plan.sync_native
    sync_thread = plan.sync_thread
    async_native = plan.async_native
    mounts_map = plan.mounts
    unmatched = plan.unmatched
    get_handler = handlers.get
    mount_count = len(mount_runners)

    for idx, request in enumerate(batch):
        hid = request.handler_id
        spec = get_handler(hid)
        if spec is not None:
            if spec.is_async:
                async_native.append((idx, request, spec))
            elif spec.sync_to_thread:
                sync_thread.append((idx, request, spec))
            else:
                sync_native.append((idx, request, spec))
            continue

        if mount_count and (hid & _MOUNT_HANDLER_MASK) == _MOUNT_HANDLER_MASK:
            mount_idx = hid & _MOUNT_INDEX_MASK
            if mount_idx < mount_count:
                prefix = mount_runners[mount_idx][0]
                mounts_map.setdefault(prefix, []).append((idx, request))
                continue

        unmatched.append((idx, request))

    return plan


def _schedule_coros(scheduler: EventLoopPool, coros: list[Coroutine[Any, Any, Any]]) -> None:
    """Schedule coroutines onto an EventLoopPool with a single cross-thread wake."""
    if not coros:
        return
    scheduler.spawn_batch(coros)


def get_worker_executor(min_workers: int = 32) -> ThreadPoolExecutor:
    """Return the lazily initialized worker-scoped ThreadPoolExecutor."""
    global _WORKER_EXECUTOR
    with _EXECUTOR_LOCK:
        if _WORKER_EXECUTOR is None:
            _WORKER_EXECUTOR = ThreadPoolExecutor(
                max_workers=max(1, min_workers),
                thread_name_prefix="vertebra-worker",
            )
        return _WORKER_EXECUTOR


def shutdown_worker_executor(wait: bool = True) -> None:
    """Atomically clear and shut down the cached worker-scoped ThreadPoolExecutor."""
    global _WORKER_EXECUTOR
    with _EXECUTOR_LOCK:
        pool = _WORKER_EXECUTOR
        _WORKER_EXECUTOR = None
    if pool is not None:
        pool.shutdown(wait=wait)


def dispatch_batch(
    partitioned: BatchDispatchPlan,
    mount_runners: Sequence[tuple[str, Any, str]],
    scheduler: EventLoopPool | None = None,
    *,
    mount_lookup: dict[str, tuple[Any, str]] | None = None,
    submit: Callable[[Any], None] | None = None,
    submit_raw: Callable[..., None] | None = None,
    executor: ThreadPoolExecutor | None = None,
    exception_context: ExceptionDispatchContext | None = None,
    contexts_premerged: bool = False,
) -> None:
    """Dispatch a partitioned batch to native handlers and mounts."""
    dispatch_ctx = exception_context if exception_context is not None else _DEFAULT_EXCEPTION_CONTEXT

    active_submit = submit or submit_response
    active_submit_raw = submit_raw if submit_raw is not None else (submit_response_raw if submit is None else None)
    use_native_batch_submit = (submit is None or submit is submit_response) and (
        submit_raw is None or submit_raw is submit_response_raw
    )
    raw_batch: list[tuple[int, int, Any] | tuple[int, int, Any, bytes]] = []

    if partitioned.sync_native:
        if use_native_batch_submit:
            append_raw = raw_batch.append
            for _idx, request, spec in partitioned.sync_native:
                req_id = request.request_id
                status = spec.status_code
                route_ctx = spec.exception_context
                effective_ctx = (
                    dispatch_ctx
                    if route_ctx is None
                    else (route_ctx if contexts_premerged else dispatch_ctx.merge_route(route_ctx))
                )
                try:
                    raw = spec.invoker(request)
                    if effective_ctx.before_send and _runs_before_send(raw):
                        _submit_with_before_send(raw, request, req_id, status, effective_ctx, active_submit, scheduler)
                    elif isinstance(raw, _RAW_BUFFER_TYPES):
                        append_raw((req_id, status, raw))
                    elif isinstance(raw, str):
                        append_raw((req_id, status, raw.encode("utf-8")))
                    elif isinstance(raw, Response):
                        if raw.request_id == 0:
                            raw.request_id = req_id
                        active_submit(raw)
                    elif _is_potential_special_return(raw):
                        if raw_batch:
                            submit_batch_raw(raw_batch)
                            raw_batch.clear()
                        direct_complete = (
                            functools.partial(
                                _notify_direct_submit,
                                effective_ctx,
                                request,
                                _direct_submit_status(raw, status),
                            )
                            if effective_ctx.before_send
                            else None
                        )
                        _submit_coerced(
                            raw,
                            req_id,
                            active_submit,
                            active_submit_raw,
                            status_code=status,
                            scheduler=scheduler,
                            on_complete=direct_complete,
                        )
                    else:
                        append_raw((req_id, status, encode_json_bytes(raw), _JSON_CONTENT_TYPE_COMPACT))
                except Exception as exc:
                    _submit_exception(exc, request, effective_ctx, active_submit, scheduler)
        else:
            for _idx, request, spec in partitioned.sync_native:
                req_id = request.request_id
                route_ctx = spec.exception_context
                effective_ctx = (
                    dispatch_ctx
                    if route_ctx is None
                    else (route_ctx if contexts_premerged else dispatch_ctx.merge_route(route_ctx))
                )
                try:
                    raw = spec.invoker(request)
                    if effective_ctx.before_send and _runs_before_send(raw):
                        _submit_with_before_send(
                            raw,
                            request,
                            req_id,
                            spec.status_code,
                            effective_ctx,
                            active_submit,
                            scheduler,
                        )
                    else:
                        direct_complete = (
                            functools.partial(
                                _notify_direct_submit,
                                effective_ctx,
                                request,
                                _direct_submit_status(raw, spec.status_code),
                            )
                            if effective_ctx.before_send
                            else None
                        )
                        _submit_coerced(
                            raw,
                            req_id,
                            active_submit,
                            active_submit_raw,
                            status_code=spec.status_code,
                            scheduler=scheduler,
                            on_complete=direct_complete,
                        )
                except Exception as exc:
                    _submit_exception(exc, request, effective_ctx, active_submit, scheduler)

    if partitioned.sync_thread:
        active_exec = executor or get_worker_executor()
        for _idx, request, spec in partitioned.sync_thread:
            route_ctx = spec.exception_context
            thread_ctx = (
                dispatch_ctx
                if route_ctx is None
                else (route_ctx if contexts_premerged else dispatch_ctx.merge_route(route_ctx))
            )

            def _dispatch_sync_item(
                req: Request = request,
                s: HandlerSpec = spec,
                ctx: ExceptionDispatchContext = thread_ctx,
            ) -> None:
                req_id = req.request_id
                try:
                    raw = s.invoker(req)
                    if ctx.before_send and _runs_before_send(raw):
                        _submit_with_before_send(raw, req, req_id, s.status_code, ctx, active_submit, scheduler)
                    else:
                        direct_complete = (
                            functools.partial(
                                _notify_direct_submit,
                                ctx,
                                req,
                                _direct_submit_status(raw, s.status_code),
                            )
                            if ctx.before_send
                            else None
                        )
                        _submit_coerced(
                            raw,
                            req_id,
                            active_submit,
                            active_submit_raw,
                            status_code=s.status_code,
                            scheduler=scheduler,
                            on_complete=direct_complete,
                        )
                except Exception as exc:
                    _submit_exception(exc, req, ctx, active_submit, scheduler)

            active_exec.submit(_dispatch_sync_item)

    if partitioned.async_native:
        native_eligible = (
            use_native_batch_submit
            and not dispatch_ctx.has_custom_pipeline
            and (scheduler is None or scheduler.size == 1)
        )
        native_items: list[tuple[int, Any, int]] = []
        async_coros: list[Coroutine[Any, Any, None]] = []
        for _idx, request, spec in partitioned.async_native:
            req_id = request.request_id
            route_ctx = spec.exception_context
            effective_ctx = (
                dispatch_ctx
                if route_ctx is None
                else (route_ctx if contexts_premerged else dispatch_ctx.merge_route(route_ctx))
            )
            try:
                coro = spec.invoker(request)
            except Exception as exc:
                _submit_exception(exc, request, effective_ctx, active_submit, scheduler)
                continue
            has_custom_pipeline = effective_ctx.has_custom_pipeline
            if native_eligible and not has_custom_pipeline:
                stub = _AsyncErrorStub(req_id, request.method, request.path)
                native_items.append((req_id, _guard_native_coro(coro, stub, effective_ctx), spec.status_code))
                continue
            err_target: Request | _AsyncErrorStub = (
                request if has_custom_pipeline else _AsyncErrorStub(req_id, request.method, request.path)
            )
            async_coros.append(
                _await_async_item(
                    coro,
                    req_id,
                    err_target,
                    active_submit,
                    active_submit_raw,
                    spec.status_code,
                    exception_context=effective_ctx,
                )
            )
        if native_items:
            if raw_batch:
                submit_batch_raw(raw_batch)
                raw_batch.clear()
            drive_native_batch(
                native_items,
                loop_obj=scheduler.primary_loop if scheduler is not None else None,
            )
        if async_coros and scheduler is not None:
            _schedule_coros(scheduler, async_coros)

    if partitioned.mounts:
        resolved_lookup = mount_lookup or {prefix: (adapter, protocol) for prefix, adapter, protocol in mount_runners}
        for prefix, entries in partitioned.mounts.items():
            adapter, protocol = resolved_lookup[prefix]
            if protocol == "asgi":
                adapter.spawn_batch([req for _idx, req in entries])
            elif protocol == "rsgi":
                if use_native_batch_submit:
                    adapter.spawn_batch(
                        [req for _idx, req in entries],
                        loop=scheduler.next_loop() if scheduler is not None else None,
                    )
                else:
                    rsgi_coros: list[Coroutine[Any, Any, None]] = []
                    for _idx, request in entries:

                        async def _dispatch_rsgi_item(
                            req: Request = request,
                            a: Any = adapter,
                        ) -> None:
                            try:
                                raw = await a.run_single(req)
                                _submit_coerced(raw, req.request_id, active_submit, active_submit_raw)
                            except Exception as exc:
                                active_submit(
                                    await handle_exception_async(
                                        exc, req, dispatch_ctx, coerce_response=_coerce_response
                                    )
                                )

                        rsgi_coros.append(_dispatch_rsgi_item())

                    if scheduler is not None:
                        _schedule_coros(scheduler, rsgi_coros)
            elif protocol == "wsgi":
                if use_native_batch_submit:
                    adapter.spawn_batch([req for _idx, req in entries])
                elif executor is not None:
                    for _idx, request in entries:

                        def _dispatch_wsgi_item(req: Any = request, a: Any = adapter) -> None:
                            try:
                                resp = a(req)
                                active_submit(resp)
                            except Exception as exc:
                                active_submit(
                                    handle_exception_sync(exc, req, dispatch_ctx, coerce_response=_coerce_response)
                                )

                        executor.submit(_dispatch_wsgi_item)
                else:
                    for _idx, request in entries:
                        try:
                            resp = adapter(request)
                            active_submit(resp)
                        except Exception as exc:
                            active_submit(
                                handle_exception_sync(exc, request, dispatch_ctx, coerce_response=_coerce_response)
                            )

    if partitioned.unmatched:
        if _has_custom_not_found(dispatch_ctx):
            for _idx, request in partitioned.unmatched:
                _submit_exception(NotFoundException(), request, dispatch_ctx, active_submit, scheduler)
        elif use_native_batch_submit:
            for _idx, request in partitioned.unmatched:
                raw_batch.append((request.request_id, 404, b"not found"))
        else:
            for _idx, request in partitioned.unmatched:
                req_id = request.request_id
                if active_submit_raw is not None:
                    active_submit_raw(req_id, 404, b"not found")
                else:
                    active_submit(Response.error(404, req_id))

    if raw_batch:
        submit_batch_raw(raw_batch)


def _build_default_route_registry(
    dependencies: Mapping[DependencyKey, Provider] | None = None,
) -> DIRegistry:
    """Build a frozen default DIRegistry seeded with standard framework scopes and types."""
    registry = DIRegistry()
    registry.register_seed(Vertebra, scope="app")
    registry.register_seed(State, scope="app")
    registry.register_seed(Request, scope="request")
    registry.register_seed(SecurityContext, scope="request")
    registry.register_seed(Principal, scope="request")
    if dependencies:
        registry.register_many(dependencies)
    return registry.freeze()


def _unwrap_optional_type(annotation: Any) -> tuple[Any, bool]:
    """Unwrap a single-member Optional union into ``(inner_type, allows_none)``."""
    origin = get_origin(annotation)
    if origin is Union or origin is types.UnionType:
        args = get_args(annotation)
        non_none = [arg for arg in args if arg is not type(None)]
        if len(non_none) == 1 and len(non_none) < len(args):
            return non_none[0], True
    return annotation, annotation is type(None)


def _match_seed_annotation(
    annotation: Any,
    route_registry: DIRegistry | None,
) -> tuple[type[Any] | None, bool]:
    """Match a framework seed or registered seed type annotation, returning ``(seed_type, allows_none)``."""
    inner, allows_none = _unwrap_optional_type(annotation)
    if isinstance(inner, type):
        if inner in _FRAMEWORK_SEED_TYPES:
            return inner, allows_none
        if route_registry is not None:
            provider = route_registry.providers.get(inner)
            if provider is not None and provider.is_seed:
                return inner, allows_none
    return None, False


def _can_solve_subgraph_sync_fast(
    route_registry: DIRegistry,
    root_key: DependencyKey,
    *,
    req_scope_index: int | None,
    handler_scope_index: int | None,
    app_scope_index: int | None,
    app_providers: Mapping[DependencyKey, Provider] | None = None,
) -> bool:
    """Return True when ``root_key`` and its transitive dependencies can resolve via ``solve_sync_fast``."""
    root_plan = route_registry.get_plan(root_key)
    if root_plan.is_subgraph_async or root_plan.is_subgraph_generator or root_plan.requires_thread:
        return False
    target_scope_index = root_plan.scope_index
    if target_scope_index == app_scope_index:
        return app_providers is not None and root_key in app_providers
    if target_scope_index not in (req_scope_index, handler_scope_index):
        return False

    stack: list[DependencyKey] = [root_key]
    visited: set[DependencyKey] = set()
    while stack:
        current = stack.pop()
        if current in visited:
            continue
        visited.add(current)
        plan = route_registry.get_plan(current)
        if plan.scope_index == app_scope_index:
            if app_providers is None or current not in app_providers:
                return False
        elif plan.scope_index != target_scope_index:
            return False
        for _, dep_key in plan.dep_params:
            stack.append(dep_key)
        for _, seed_key in plan.seed_params:
            stack.append(seed_key)
    return True


def _resolve_standalone_seed(
    plan: _ParamPlan,
    app_ctx: DIContext | None,
) -> Any:
    """Resolve a framework seed parameter when no route DIRegistry is attached."""
    seed_key = plan.di_key
    if seed_key is not None and app_ctx is not None and app_ctx.has_seed(seed_key):
        return app_ctx.solve_sync(seed_key)

    if plan.has_default:
        return plan.default
    if plan.allows_none:
        return None
    if seed_key is not None:
        raise MissingSeedError(seed_key)
    msg = f"Seed {seed_key!r} was not provided for handler parameter {plan.name!r}"
    raise DIScopeError(msg)


def _resolve_sync_fast_di_arg(
    plan: _ParamPlan,
    di_key: DependencyKey,
    validated: Mapping[ParamKey, Any],
    registry: DIRegistry,
    app_ctx: DIContext | None,
    app_scope_index: int | None,
    req_seeds: Mapping[DependencyKey, Any],
    req_scope_index: int | None,
    handler_scope_index: int | None,
    req_cache: dict[DependencyKey, Any],
    handler_cache: dict[DependencyKey, Any],
) -> Any:
    """Resolve one DI parameter on the allocation-free pure-sync fast path."""
    if plan.is_seed:
        if req_scope_index is not None and plan.scope_index == req_scope_index:
            if di_key in req_seeds:
                return req_seeds[di_key]
            if plan.has_default:
                return plan.default
            if plan.allows_none:
                return None
            raise MissingSeedError(di_key, scope="request")
        if app_ctx is not None and plan.scope_index == app_scope_index:
            if app_ctx.has_seed(di_key):
                return app_ctx.solve_sync(di_key)
            if plan.has_default:
                return plan.default
            if plan.allows_none:
                return None
            raise MissingSeedError(di_key, scope=app_ctx.scope)
        if plan.has_default:
            return plan.default
        if plan.allows_none:
            return None
        raise MissingSeedError(di_key)

    if app_ctx is not None and plan.scope_index == app_scope_index:
        return app_ctx.solve_sync(di_key)
    if req_scope_index is not None and plan.scope_index == req_scope_index:
        return DIContext.solve_sync_fast(
            registry,
            req_scope_index,
            di_key,
            parent=app_ctx,
            seeds=req_seeds,
            request_params=validated,
            local_cache=req_cache,
        )
    if handler_scope_index is not None and plan.scope_index == handler_scope_index:
        return DIContext.solve_sync_fast(
            registry,
            handler_scope_index,
            di_key,
            parent=app_ctx,
            seeds=req_seeds,
            request_params=validated,
            local_cache=handler_cache,
        )
    return DIContext.solve_sync_fast(
        registry,
        plan.scope_index,
        di_key,
        parent=app_ctx,
        seeds=req_seeds,
        request_params=validated,
    )


def _assemble_sync_fast_args(
    plans: tuple[_ParamPlan, ...],
    request: Request,
    validated: Mapping[ParamKey, Any],
    registry: DIRegistry,
    app_ctx: DIContext | None,
    req_seeds: Mapping[DependencyKey, Any],
    req_scope_index: int | None,
    handler_scope_index: int | None,
) -> list[Any]:
    """Assemble handler arguments on the zero-allocation pure-sync fast path."""
    app_scope_index = app_ctx.scope_index if app_ctx is not None else None
    req_cache: dict[DependencyKey, Any] = {}
    handler_cache: dict[DependencyKey, Any] = {}
    args: list[Any] = []
    append = args.append
    for plan in plans:
        kind = plan.kind
        if kind == "param":
            if plan.param_key is not None and plan.param_key in validated:
                append(validated[plan.param_key])
            else:
                append(plan.default if plan.has_default else None)
        elif kind == "request":
            append(request)
        elif kind == "di" and plan.di_key is not None:
            append(
                _resolve_sync_fast_di_arg(
                    plan,
                    plan.di_key,
                    validated,
                    registry,
                    app_ctx,
                    app_scope_index,
                    req_seeds,
                    req_scope_index,
                    handler_scope_index,
                    req_cache,
                    handler_cache,
                )
            )
        elif kind == "default":
            append(plan.default)
        elif kind == "seed":
            append(_resolve_standalone_seed(plan, app_ctx))
        else:
            append(plan.default if plan.has_default else None)
    return args


def _assemble_sync_args(
    plans: tuple[_ParamPlan, ...],
    request: Request,
    validated: Mapping[ParamKey, Any],
    ctx: DIContext | None,
) -> list[Any]:
    """Assemble positional handler arguments synchronously from validated params and an optional DIContext."""
    args: list[Any] = []
    append = args.append
    for plan in plans:
        kind = plan.kind
        if kind == "param":
            if plan.param_key is not None and plan.param_key in validated:
                append(validated[plan.param_key])
            else:
                append(plan.default if plan.has_default else None)
        elif kind == "request":
            append(request)
        elif kind == "di" and plan.di_key is not None and ctx is not None:
            if plan.is_seed and not ctx.has_seed(plan.di_key):
                if plan.has_default:
                    append(plan.default)
                    continue
                if plan.allows_none:
                    append(None)
                    continue
            append(ctx.solve_sync(plan.di_key))
        elif kind == "di_context":
            append(ctx if ctx is not None else (plan.default if plan.has_default else None))
        elif kind == "default":
            append(plan.default)
        elif kind == "seed":
            append(_resolve_standalone_seed(plan, ctx))
        else:
            append(plan.default if plan.has_default else None)
    return args


async def _assemble_async_args(
    plans: tuple[_ParamPlan, ...],
    request: Request,
    validated: Mapping[ParamKey, Any],
    ctx: DIContext | None,
) -> list[Any]:
    """Assemble positional handler arguments asynchronously from validated params and an optional DIContext."""
    args: list[Any] = []
    append = args.append
    for plan in plans:
        kind = plan.kind
        if kind == "param":
            if plan.param_key is not None and plan.param_key in validated:
                append(validated[plan.param_key])
            else:
                append(plan.default if plan.has_default else None)
        elif kind == "request":
            append(request)
        elif kind == "di" and plan.di_key is not None and ctx is not None:
            if plan.is_seed and not ctx.has_seed(plan.di_key):
                if plan.has_default:
                    append(plan.default)
                    continue
                if plan.allows_none:
                    append(None)
                    continue
            append(await ctx.solve(plan.di_key))
        elif kind == "di_context":
            append(ctx if ctx is not None else (plan.default if plan.has_default else None))
        elif kind == "default":
            append(plan.default)
        elif kind == "seed":
            append(_resolve_standalone_seed(plan, ctx))
        else:
            append(plan.default if plan.has_default else None)
    return args


def _select_security_provider_key(req_ctx: DIContext) -> tuple[DependencyKey | None, bool]:
    """Select the DI key and wrap-as-principal flag for SecurityContext resolution."""
    providers = req_ctx.registry.providers
    sec_provider = providers.get(SecurityContext)
    if sec_provider is not None and (not sec_provider.is_seed or req_ctx.has_seed(SecurityContext)):
        return SecurityContext, False
    if "security_context" in providers:
        return "security_context", False
    prin_provider = providers.get(Principal)
    if prin_provider is not None and (not prin_provider.is_seed or req_ctx.has_seed(Principal)):
        return Principal, True
    if "principal" in providers:
        return "principal", True
    return None, False


def _coerce_resolved_security_context(value: Any, *, wrap_principal: bool) -> SecurityContext:
    """Coerce a resolved SecurityContext or Principal DI value into a fail-closed SecurityContext."""
    if wrap_principal:
        return SecurityContext(principal=value if isinstance(value, Principal) else None)
    if isinstance(value, SecurityContext):
        return value
    return SecurityContext(principal=None)


def _resolve_security_context_sync(
    req_ctx: DIContext | None,
) -> SecurityContext:
    """Resolve a SecurityContext from the active request DIContext synchronously, failing closed when absent."""
    if req_ctx is None:
        return SecurityContext(principal=None)
    key, wrap_principal = _select_security_provider_key(req_ctx)
    if key is None:
        return SecurityContext(principal=None)
    return _coerce_resolved_security_context(req_ctx.solve_sync(key), wrap_principal=wrap_principal)


async def _resolve_security_context_async(
    req_ctx: DIContext | None,
) -> SecurityContext:
    """Resolve a SecurityContext from the active request DIContext asynchronously, failing closed when absent."""
    if req_ctx is None:
        return SecurityContext(principal=None)
    key, wrap_principal = _select_security_provider_key(req_ctx)
    if key is None:
        return SecurityContext(principal=None)
    return _coerce_resolved_security_context(await req_ctx.solve(key), wrap_principal=wrap_principal)


def _build_route_exception_context(
    bound_route: Route | None,
    app_hooks: tuple[Any, Any, Any, Any] | None,
) -> ExceptionDispatchContext | None:
    """Build the route-scoped exception context from route handlers and app hooks, or None when both are empty."""
    handlers = bound_route.exception_handlers if bound_route is not None else None
    after_exception, before_send, debug, app_encoders = app_hooks if app_hooks is not None else ((), (), False, None)
    route_encoders = bound_route.type_encoders if bound_route is not None else None
    merged_encoders: dict[Any, Callable[[Any], Any]] | None
    if app_encoders and route_encoders:
        merged_encoders = {**app_encoders, **route_encoders}
    elif route_encoders:
        merged_encoders = dict(route_encoders)
    elif app_encoders:
        merged_encoders = dict(app_encoders)
    else:
        merged_encoders = None
    if not handlers and not after_exception and not before_send and not debug and not merged_encoders:
        return None
    return ExceptionDispatchContext(
        exception_handlers=dict(handlers) if handlers else {},
        after_exception=tuple(after_exception or ()),
        before_send=tuple(before_send or ()),
        debug=bool(debug),
        type_encoders=merged_encoders,
    )


def _compile_guard_plans(
    guards: Sequence[Callable[..., Any]],
    *,
    bound_route: Route | None,
    route_registry: DIRegistry | None,
    path_param_names: frozenset[str],
) -> tuple[tuple[_GuardPlan, ...], list[ParamDeclaration], list[DependencyKey]]:
    """Compile guard argument bindings once, returning plans, request parameter declarations, and DI keys."""
    plans: list[_GuardPlan] = []
    param_decls: list[ParamDeclaration] = []
    di_keys: list[DependencyKey] = []
    security_plan: _GuardPlan | None = None

    for guard in guards:
        if isinstance(guard, Guard):
            if security_plan is None:
                security_plan = _compile_security_guard_plan(guard, route_registry, di_keys)
                plans.append(security_plan)
            else:
                plans.append(msgspec.structs.replace(security_plan, guard=guard))
            continue
        plans.append(
            _compile_callable_guard_plan(
                guard,
                bound_route=bound_route,
                route_registry=route_registry,
                path_param_names=path_param_names,
                param_decls=param_decls,
                di_keys=di_keys,
            )
        )
    return tuple(plans), param_decls, di_keys


def _compile_security_guard_plan(
    guard: Guard,
    route_registry: DIRegistry | None,
    di_keys: list[DependencyKey],
) -> _GuardPlan:
    """Pre-resolve which SecurityContext or Principal provider a Guard instance evaluates against."""
    security_keys = collect_guard_security_keys(route_registry.providers) if route_registry is not None else []
    security_ctx_key: DependencyKey | None = None
    principal_key: DependencyKey | None = None
    security_ctx_scope_index = -1
    principal_scope_index = -1
    is_async = False
    if route_registry is not None:
        for key in security_keys:
            plan = route_registry.get_plan(key)
            is_async = is_async or plan.is_subgraph_async or plan.requires_thread
            if key not in di_keys:
                di_keys.append(key)
            if key is SecurityContext or key == "security_context":
                security_ctx_key = key
                security_ctx_scope_index = plan.scope_index
            else:
                principal_key = key
                principal_scope_index = plan.scope_index
    return _GuardPlan(
        guard=guard,
        is_security_guard=True,
        is_async=is_async,
        security_ctx_di_key=security_ctx_key,
        principal_di_key=principal_key,
        security_ctx_scope_index=security_ctx_scope_index,
        principal_scope_index=principal_scope_index,
    )


def _compile_callable_guard_plan(
    guard: Callable[..., Any],
    *,
    bound_route: Route | None,
    route_registry: DIRegistry | None,
    path_param_names: frozenset[str],
    param_decls: list[ParamDeclaration],
    di_keys: list[DependencyKey],
) -> _GuardPlan:
    """Compile positional argument bindings for a callable guard, validating DI scopes and parameter markers."""
    guard_name = getattr(guard, "__qualname__", None) or getattr(guard, "__name__", repr(guard))
    bindings = (
        route_registry.resolve_callable_bindings(guard)
        if route_registry is not None
        else inspect_callable_bindings(guard)
    )
    args: list[_GuardArg] = []
    is_async = inspect.iscoroutinefunction(guard) or inspect.iscoroutinefunction(type(guard).__call__)

    for position, binding in enumerate(bindings):
        if binding.is_variadic:
            msg = f"Guard {guard_name!r} cannot declare variadic parameter {binding.name!r}"
            raise DIRegistrationError(msg)

        if binding.marker is not None:
            dep_key = binding.dependency_key
            if dep_key is not None and route_registry is not None and dep_key in route_registry.providers:
                provider_scope = route_registry.providers[dep_key].scope
                if provider_scope not in _GUARD_DI_SCOPES:
                    msg = (
                        f"Guard {guard_name!r} parameter {binding.name!r} requests {provider_scope!r}-scoped "
                        f"dependency {dep_key!r}; guards resolve only 'app' or 'request' scoped providers"
                    )
                    raise DIScopeError(msg)
                plan = route_registry.get_plan(dep_key)
                _, di_allows_none = _unwrap_optional_type(binding.annotation)
                is_async = is_async or plan.is_subgraph_async or plan.requires_thread
                if dep_key not in di_keys:
                    di_keys.append(dep_key)
                args.append(
                    _GuardArg(
                        kind="di",
                        key=dep_key,
                        has_default=binding.has_default,
                        default=binding.default,
                        allows_none=di_allows_none,
                        is_seed=plan.provider.is_seed,
                        scope_index=plan.scope_index,
                    )
                )
                continue
            if binding.has_default:
                args.append(_GuardArg(kind="di", has_default=True, default=binding.default))
                continue
            if dep_key is None:
                msg = (
                    f"Guard {guard_name!r} parameter {binding.name!r} "
                    "declares a TypeDependency marker without a concrete type annotation"
                )
                raise DIRegistrationError(msg)
            raise MissingProviderError(
                dep_key,
                consumer=f"guard {guard_name!r} parameter {binding.name!r}",
            )

        inner, allows_none = _unwrap_optional_type(binding.annotation)
        seed_kind = _guard_seed_kind(inner)
        if seed_kind is not None:
            if route_registry is not None and (seed_kind == "security_context" or seed_kind == "principal"):
                for security_key in collect_guard_security_keys(route_registry.providers):
                    security_plan = route_registry.get_plan(security_key)
                    is_async = is_async or security_plan.is_subgraph_async or security_plan.requires_thread
                    if security_key not in di_keys:
                        di_keys.append(security_key)
            args.append(
                _GuardArg(
                    kind=seed_kind,
                    key=bound_route if seed_kind == "route" else inner,
                    has_default=binding.has_default,
                    default=binding.default,
                    allows_none=allows_none,
                )
            )
            continue

        param_decl = extract_param_declaration(
            binding.name,
            binding.raw_annotation,
            has_default=binding.has_default,
            default=binding.default,
            path_param_names=path_param_names,
            require_explicit_marker=True,
        )
        if param_decl is not None:
            param_decls.append(param_decl)
            args.append(
                _GuardArg(
                    kind="param",
                    key=param_decl.param_key,
                    has_default=param_decl.has_default,
                    default=param_decl.default,
                )
            )
            continue

        if position == 0:
            args.append(_GuardArg(kind="request"))
            continue
        if position == 1:
            args.append(_GuardArg(kind="route", key=bound_route))
            continue

        msg = (
            f"Guard {guard_name!r} parameter {binding.name!r} has unsupported annotation "
            f"{binding.raw_annotation!r}; declare a typed Request/Route/framework seed, an explicit "
            "Dependency marker, or an explicit request parameter marker"
        )
        raise DIRegistrationError(msg)

    return _GuardPlan(guard=guard, is_async=is_async, args=tuple(args))


def _guard_seed_kind(annotation: Any) -> _GuardArgKind | None:
    """Map a framework seed annotation onto its guard argument kind, or None when it is not a seed type."""
    if annotation is Request:
        return "request"
    if annotation is Route:
        return "route"
    if annotation is DIContext:
        return "di_context"
    if annotation is Vertebra:
        return "app"
    if annotation is State:
        return "state"
    if annotation is SecurityContext:
        return "security_context"
    if annotation is Principal:
        return "principal"
    return None


def _guard_arg_fallback(arg: _GuardArg, guard: Callable[..., Any]) -> Any:
    """Return the default or None for an unresolved guard argument, raising DIScopeError otherwise."""
    if arg.has_default:
        return arg.default
    if arg.allows_none:
        return None
    guard_name = getattr(guard, "__name__", repr(guard))
    msg = f"Guard {guard_name} argument {arg.key!r} of kind {arg.kind!r} was not provided"
    raise DIScopeError(msg)


def _resolve_guard_static_arg(
    arg: _GuardArg,
    guard: Callable[..., Any],
    request: Request,
    validated: Mapping[ParamKey, Any],
    seed_ctx: DIContext | None,
) -> Any:
    """Resolve request, route, validated parameter, and app-scoped seed guard arguments."""
    kind = arg.kind
    if kind == "request":
        return request
    if kind == "route":
        return arg.key
    if kind == "di_context":
        if seed_ctx is not None:
            return seed_ctx
        return _guard_arg_fallback(arg, guard)
    if kind == "param":
        if arg.key in validated:
            return validated[arg.key]
        return arg.default if arg.has_default else None
    if seed_ctx is not None and seed_ctx.has_seed(arg.key):
        return seed_ctx.solve_sync(arg.key)
    return _guard_arg_fallback(arg, guard)


def _raise_guard_rejected(guard: Callable[..., Any]) -> None:
    """Raise PermissionDeniedError for a guard that rejected the request."""
    guard_name = getattr(guard, "__name__", repr(guard))
    msg = f"Guard {guard_name} rejected request"
    raise PermissionDeniedError(msg)


def _resolve_guard_principal(arg: _GuardArg, guard: Callable[..., Any], sec_ctx: SecurityContext) -> Any:
    """Return the authenticated principal for a guard argument, rejecting requests without one."""
    principal = sec_ctx.principal
    if principal is not None or arg.allows_none:
        return principal
    if arg.has_default:
        return arg.default
    _raise_guard_rejected(guard)


def _resolve_guard_di_default_or_sentinel(
    arg: _GuardArg,
    guard: Callable[..., Any],
    req_ctx: DIContext | None,
) -> Any:
    """Return a guard DI argument default/fallback when no DI solve is needed, or _UNRESOLVED_GUARD_ARG."""
    if arg.key is None:
        return arg.default
    if req_ctx is None or (arg.is_seed and not req_ctx.has_seed(arg.key)):
        return _guard_arg_fallback(arg, guard)
    return _UNRESOLVED_GUARD_ARG


def _reject_sync_guard_result(guard: Callable[..., Any], res: Any) -> None:
    """Reject a False result and fail closed on an awaitable returned by a guard compiled as synchronous.

    A plain ``def`` wrapper around an ``async def`` guard is compiled as
    synchronous, so its coroutine can never be awaited here. The awaitable is
    closed and the request fails instead of passing unchecked.
    """
    if res is False:
        _raise_guard_rejected(guard)
    if inspect.isawaitable(res):
        if inspect.iscoroutine(res):
            res.close()
        guard_name = getattr(guard, "__name__", repr(guard))
        msg = (
            f"Guard {guard_name} returned an awaitable from a synchronous callable; "
            "declare the guard, or the wrapper around it, with 'async def'"
        )
        raise TypeError(msg)


def _enforce_guards_sync(
    plans: tuple[_GuardPlan, ...],
    request: Request,
    req_ctx: DIContext | None,
    validated: Mapping[ParamKey, Any] = _EMPTY_VALIDATED_PARAMS,
    app_ctx: DIContext | None = None,
) -> None:
    """Evaluate pre-compiled synchronous guard plans, raising PermissionDeniedError on rejection."""
    sec_ctx: SecurityContext | None = None
    seed_ctx = req_ctx if req_ctx is not None else app_ctx
    for plan in plans:
        guard = plan.guard
        if plan.is_security_guard:
            if sec_ctx is None:
                sec_ctx = _resolve_security_context_sync(req_ctx)
            sec_ctx.enforce(cast("Guard", guard))
            continue
        if not plan.args:
            res = guard()
        else:
            call_args: list[Any] = []
            for arg in plan.args:
                kind = arg.kind
                if kind == "di":
                    resolved = _resolve_guard_di_default_or_sentinel(arg, guard, req_ctx)
                    call_args.append(
                        req_ctx.solve_sync(arg.key)
                        if resolved is _UNRESOLVED_GUARD_ARG and req_ctx is not None
                        else resolved
                    )
                elif kind == "security_context" or kind == "principal":
                    if sec_ctx is None:
                        sec_ctx = _resolve_security_context_sync(req_ctx)
                    call_args.append(
                        sec_ctx if kind == "security_context" else _resolve_guard_principal(arg, guard, sec_ctx)
                    )
                else:
                    call_args.append(_resolve_guard_static_arg(arg, guard, request, validated, seed_ctx))
            res = guard(*call_args)
        if res is not True and res is not None:
            _reject_sync_guard_result(guard, res)


async def _enforce_guards_async(
    plans: tuple[_GuardPlan, ...],
    request: Request,
    req_ctx: DIContext | None,
    validated: Mapping[ParamKey, Any] = _EMPTY_VALIDATED_PARAMS,
    app_ctx: DIContext | None = None,
) -> None:
    """Evaluate pre-compiled sync and async guard plans, raising PermissionDeniedError on rejection."""
    sec_ctx: SecurityContext | None = None
    seed_ctx = req_ctx if req_ctx is not None else app_ctx
    for plan in plans:
        guard = plan.guard
        if plan.is_security_guard:
            if sec_ctx is None:
                sec_ctx = await _resolve_security_context_async(req_ctx)
            sec_ctx.enforce(cast("Guard", guard))
            continue
        if not plan.args:
            res = guard()
        else:
            call_args: list[Any] = []
            for arg in plan.args:
                kind = arg.kind
                if kind == "di":
                    resolved = _resolve_guard_di_default_or_sentinel(arg, guard, req_ctx)
                    call_args.append(
                        await req_ctx.solve(arg.key)
                        if resolved is _UNRESOLVED_GUARD_ARG and req_ctx is not None
                        else resolved
                    )
                elif kind == "security_context" or kind == "principal":
                    if sec_ctx is None:
                        sec_ctx = await _resolve_security_context_async(req_ctx)
                    call_args.append(
                        sec_ctx if kind == "security_context" else _resolve_guard_principal(arg, guard, sec_ctx)
                    )
                else:
                    call_args.append(_resolve_guard_static_arg(arg, guard, request, validated, seed_ctx))
            res = guard(*call_args)
        if inspect.isawaitable(res):
            res = await res
        if res is False:
            _raise_guard_rejected(guard)


def _resolve_asgi_batch_timeout() -> float | None:
    """Resolve ``VERTEBRA_ASGI_BATCH_TIMEOUT`` (seconds) for buffered sharded batches.

    Unset or empty means the 30 second default. ``0`` or ``none`` (any case) disables the
    timeout. Any other value must be a positive number of seconds.

    Raises:
        ImproperConfigurationError: When the value is negative or not a number.
    """
    raw = os.environ.get("VERTEBRA_ASGI_BATCH_TIMEOUT", "").strip()
    if not raw:
        return _DEFAULT_ASGI_BATCH_TIMEOUT_SECONDS
    if raw.lower() == "none":
        return None
    msg = f"VERTEBRA_ASGI_BATCH_TIMEOUT must be a non-negative number of seconds or 'none', got {raw!r}"
    try:
        timeout = float(raw)
    except ValueError as exc:
        raise ImproperConfigurationError(msg) from exc
    if timeout < 0:
        raise ImproperConfigurationError(msg)
    return None if timeout == 0 else timeout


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
    except Exception:
        return True


def _annotation_admits_type(annotation: Any, target_cls: type) -> bool:
    """Return True when a resolved annotation, union member, or ``Annotated`` base can hold ``target_cls``."""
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
    if isinstance(origin, type):
        return issubclass(target_cls, origin)
    return True


def _is_potential_special_return(raw: Any) -> bool:
    """Return True when a handler result may be a streaming, Arrow, storage, buffered struct, or tuple response."""
    if raw is None or isinstance(raw, _PLAIN_RETURN_TYPES):
        return False
    if isinstance(raw, _DIRECT_SUBMIT_TYPES):
        return True
    if isinstance(raw, msgspec.Struct):
        return getattr(type(raw), "to_fastpath_tuple", None) is not None
    if dataclasses.is_dataclass(raw):
        return False
    return isinstance(raw, tuple | AsyncIterable) or hasattr(raw, "status_code") or hasattr(raw, "status")


def _runs_before_send(raw: Any) -> bool:
    """Return True when before_send hooks apply to a successful handler result.

    Hooks run on every fully buffered result: a native response, a JSON or byte payload, and a buffered
    response struct such as an HTMX fragment or Inertia page. Streaming, Arrow, storage, and tuple results
    keep their direct submission path.
    """
    if isinstance(raw, Response) or not _is_potential_special_return(raw):
        return True
    return isinstance(raw, msgspec.Struct) and not isinstance(raw, StreamingStorageResponse)


def _is_async_storage_response(raw: Any) -> bool:
    """Return True when raw is a StreamingStorageResponse backed by an unloaded AsyncObjectStore."""
    return (
        isinstance(raw, StreamingStorageResponse)
        and raw.data is None
        and raw.store is not None
        and type(raw.store).__name__ == "AsyncObjectStore"
    )


def _is_valid_response_headers(headers: Any) -> bool:
    """Return True if headers is None, a Mapping, or a 2-tuple header sequence."""
    if headers is None or isinstance(headers, Mapping):
        return True
    if isinstance(headers, Sequence) and not isinstance(headers, str | bytes | bytearray | memoryview):
        return all(
            isinstance(item, tuple | list)
            and len(item) == 2
            and isinstance(item[0], str | bytes)
            and isinstance(item[1], str | bytes)
            for item in headers
        )
    return False


def _normalize_header_pairs(headers: Any) -> list[tuple[bytes, bytes]]:
    """Normalize a mapping or header tuple sequence into raw latin-1 byte pairs."""
    if headers is None:
        return []
    pairs: list[tuple[bytes, bytes]] = []
    items = headers.items() if isinstance(headers, Mapping) else headers
    for k, v in items:
        kb = k if isinstance(k, bytes) else str(k).encode("latin-1")
        vb = v if isinstance(v, bytes) else str(v).encode("latin-1")
        pairs.append((kb, vb))
    return pairs


def _to_str_header_pairs(byte_pairs: list[tuple[bytes, bytes]]) -> list[tuple[str, str]]:
    """Convert raw byte header pairs into latin-1 string pairs for native Response."""
    return [(k.decode("latin-1"), v.decode("latin-1")) for k, v in byte_pairs]


def _is_stream_body(body: Any) -> bool:
    """Return True when body is an AsyncIterable or a non-scalar byte-chunk Iterable."""
    if isinstance(body, AsyncIterable):
        return True
    if isinstance(body, bytes | bytearray | memoryview | str | Mapping):
        return False
    if isinstance(body, Sequence):
        return len(body) == 0 or isinstance(body[0], bytes | bytearray | memoryview)
    return isinstance(body, Iterable)


def _extract_streaming_response(
    raw: Any,
    *,
    default_status: int = 200,
) -> tuple[int, list[tuple[bytes, bytes]], AsyncIterable[Any] | Iterable[Any]] | None:
    """Extract (status, byte_headers, stream_body) when raw represents a streaming response."""
    if isinstance(raw, AsyncIterable):
        return default_status, [], raw
    if isinstance(raw, tuple) and len(raw) == 3:
        st, hdrs, body = raw
        if (
            isinstance(st, int)
            and not isinstance(st, bool)
            and 100 <= st <= 599
            and _is_valid_response_headers(hdrs)
            and _is_stream_body(body)
        ):
            return st, _normalize_header_pairs(hdrs), body
        return None
    if not isinstance(
        raw,
        bytes
        | bytearray
        | memoryview
        | str
        | Mapping
        | Sequence
        | msgspec.Struct
        | Response
        | ArrowCursor
        | RustArrowCursor,
    ) and not dataclasses.is_dataclass(raw):
        raw_status = getattr(raw, "status_code", None)
        if raw_status is None:
            raw_status = getattr(raw, "status", None)
        if isinstance(raw_status, int) and not isinstance(raw_status, bool) and 100 <= raw_status <= 599:
            for attr_name in ("stream", "iterator", "body_iterator", "content", "body"):
                cand = getattr(raw, attr_name, None)
                if cand is not None and _is_stream_body(cand):
                    return raw_status, _normalize_header_pairs(getattr(raw, "headers", None)), cand
    return None


def _extract_unary_tuple_response(raw: Any) -> tuple[int, list[tuple[str, str]], bytes] | None:
    """Extract (status, str_headers, body_bytes) when raw is a unary (status, headers, bytes|str) tuple."""
    if not (isinstance(raw, tuple) and len(raw) == 3):
        return None
    st, hdrs, body = raw
    if not (
        isinstance(st, int)
        and not isinstance(st, bool)
        and 100 <= st <= 599
        and _is_valid_response_headers(hdrs)
        and isinstance(body, bytes | bytearray | memoryview | str)
    ):
        return None
    if isinstance(body, str):
        body_bytes = body.encode("utf-8")
    elif isinstance(body, bytes):
        body_bytes = body
    else:
        body_bytes = bytes(body)
    return st, _to_str_header_pairs(_normalize_header_pairs(hdrs)), body_bytes


def _coerce_stream_chunk(item: Any) -> bytes:
    """Coerce an emitted stream chunk into raw bytes."""
    if isinstance(item, bytes):
        return item
    if isinstance(item, bytearray | memoryview):
        return bytes(item)
    if isinstance(item, str):
        return item.encode("utf-8")
    encode_fn = getattr(item, "encode", None)
    if callable(encode_fn):
        encoded = encode_fn()
        if isinstance(encoded, bytes):
            return encoded
    return bytes(item)


def _collect_sync_stream_bytes(body_iter: Iterable[Any]) -> bytes:
    """Drain a synchronous byte iterable into a single bytes buffer for buffered test callers."""
    iterator = iter(body_iter)
    close_fn = getattr(iterator, "close", None)
    try:
        return b"".join(_coerce_stream_chunk(item) for item in iterator)
    finally:
        if callable(close_fn):
            with contextlib.suppress(Exception):
                close_fn()


async def _collect_async_stream_bytes(body_iter: AsyncIterable[Any]) -> bytes:
    """Drain an asynchronous byte iterable into a single bytes buffer for buffered test callers."""
    aiterator = aiter(body_iter)
    aclose_fn = getattr(aiterator, "aclose", None)
    parts: list[bytes] = []
    try:
        async for item in aiterator:
            parts.append(_coerce_stream_chunk(item))
        return b"".join(parts)
    finally:
        if callable(aclose_fn):
            with contextlib.suppress(Exception):
                res = aclose_fn()
                if inspect.isawaitable(res):
                    await res


def _stream_sync_iterable(
    request_id: int,
    status: int,
    headers: list[tuple[bytes, bytes]],
    body_iter: Iterable[Any],
    *,
    stream_submitter: Callable[..., None] | None = None,
) -> None:
    """Flush a synchronous byte iterable progressively via submit_stream_frame."""
    active_submit = submit_stream_frame if stream_submitter is None else stream_submitter
    iterator = iter(body_iter)
    close_fn = getattr(iterator, "close", None)
    try:
        active_submit(
            request_id,
            status,
            STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT,
            headers,
            b"",
        )
        for item in iterator:
            chunk = _coerce_stream_chunk(item)
            if chunk:
                active_submit(
                    request_id,
                    status,
                    STREAM_FLAG_STREAMING,
                    None,
                    chunk,
                )
        active_submit(
            request_id,
            status,
            STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL,
            None,
            b"",
        )
    except ConnectionResetError:
        return
    except Exception:
        log.exception("Streaming sync iterator error for request %s", request_id)
        with contextlib.suppress(ConnectionResetError):
            active_submit(
                request_id,
                status,
                STREAM_FLAG_STREAMING | STREAM_FLAG_ERROR,
                None,
                b"",
            )
    finally:
        if callable(close_fn):
            with contextlib.suppress(Exception):
                close_fn()


async def _stream_async_iterable(
    request_id: int,
    status: int,
    headers: list[tuple[bytes, bytes]],
    body_iter: AsyncIterable[Any],
    *,
    stream_submitter: Callable[..., None] | None = None,
) -> None:
    """Flush an asynchronous byte iterable progressively via submit_stream_frame."""
    active_submit = submit_stream_frame if stream_submitter is None else stream_submitter
    aiterator = aiter(body_iter)
    aclose_fn = getattr(aiterator, "aclose", None)
    headers_sent = False
    terminal_sent = False
    try:
        active_submit(
            request_id,
            status,
            STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT,
            headers,
            b"",
        )
        headers_sent = True
        async for item in aiterator:
            chunk = _coerce_stream_chunk(item)
            if chunk:
                active_submit(
                    request_id,
                    status,
                    STREAM_FLAG_STREAMING,
                    None,
                    chunk,
                )
        active_submit(
            request_id,
            status,
            STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL,
            None,
            b"",
        )
        terminal_sent = True
    except ConnectionResetError:
        return
    except asyncio.CancelledError:
        if headers_sent and not terminal_sent:
            with contextlib.suppress(ConnectionResetError):
                active_submit(
                    request_id,
                    status,
                    STREAM_FLAG_STREAMING | STREAM_FLAG_ERROR,
                    None,
                    b"",
                )
        raise
    except Exception:
        log.exception("Streaming async iterator error for request %s", request_id)
        if not terminal_sent:
            with contextlib.suppress(ConnectionResetError):
                active_submit(
                    request_id,
                    status,
                    STREAM_FLAG_STREAMING | STREAM_FLAG_ERROR,
                    None,
                    b"",
                )
    finally:
        if callable(aclose_fn):
            with contextlib.suppress(Exception):
                res = aclose_fn()
                if inspect.isawaitable(res):
                    await res


def _submit_fastpath_tuple(
    sp_status: int,
    sp_headers: Sequence[tuple[bytes, bytes]],
    sp_body: bytes | memoryview,
    request_id: int,
    submit: Callable[[Any], None],
) -> None:
    """Submit a pre-serialized (status, byte_headers, body_or_view) tuple."""
    sp_str_headers = _to_str_header_pairs(list(sp_headers)) if sp_headers else None
    if isinstance(sp_body, memoryview):
        submit(Response.from_buffer(sp_status, sp_body, sp_str_headers, request_id))
        return
    submit(
        Response(
            status=sp_status,
            body=sp_body,
            headers=sp_str_headers,
            request_id=request_id,
        )
    )


async def _submit_async_storage_response(
    resp: StreamingStorageResponse,
    request_id: int,
    submit: Callable[[Any], None] = submit_response,
) -> None:
    """Resolve an AsyncObjectStore-backed StreamingStorageResponse and submit its payload."""
    sp_status, sp_headers, sp_body = await resp.to_async_fastpath_tuple()
    _submit_fastpath_tuple(sp_status, sp_headers, sp_body, request_id, submit)


def _dispatch_special_return(
    raw: Any,
    request_id: int,
    submit: Callable[[Any], None],
    *,
    status_code: int = 200,
    stream_submitter: Callable[..., None] | None = None,
) -> bool | Coroutine[Any, Any, None]:
    """Handle gRPC streams, Arrow, StreamingStorageResponse, unary tuples, or sync/async streaming returns."""
    if type(raw) is GrpcResponseStream:
        if not raw.finished:
            raw.finish(13, "handler returned an unfinished stream")
        return True
    raw_type = type(raw)
    if raw_type is TopicSubscription:
        submit_topic_subscription(request_id, raw, status_code)
        return True
    if raw_type is tuple and len(raw) == 3 and type(raw[2]) is TopicSubscription:
        hub_status, hub_headers, subscription = raw
        if (
            isinstance(hub_status, int)
            and not isinstance(hub_status, bool)
            and 100 <= hub_status <= 599
            and _is_valid_response_headers(hub_headers)
        ):
            submit_topic_subscription(request_id, subscription, hub_status, _normalize_header_pairs(hub_headers))
            return True
    if _is_async_storage_response(raw):
        return _submit_async_storage_response(raw, request_id, submit)

    special = serialize_fastpath_special_result(raw, default_status=status_code)
    if special is not None:
        sp_status, sp_headers, sp_body = special
        _submit_fastpath_tuple(sp_status, sp_headers, sp_body, request_id, submit)
        return True

    unary_tuple = _extract_unary_tuple_response(raw)
    if unary_tuple is not None:
        tup_status, tup_headers, tup_body = unary_tuple
        submit(Response(status=tup_status, body=tup_body, headers=tup_headers or None, request_id=request_id))
        return True

    stream_match = _extract_streaming_response(raw, default_status=status_code)
    if stream_match is not None:
        st_status, st_headers, st_body = stream_match
        if isinstance(st_body, AsyncIterable):
            return _stream_async_iterable(
                request_id,
                st_status,
                st_headers,
                st_body,
                stream_submitter=stream_submitter,
            )
        _stream_sync_iterable(
            request_id,
            st_status,
            st_headers,
            st_body,
            stream_submitter=stream_submitter,
        )
        return True

    return False


def _try_submit_native_special_return(
    raw: Any,
    request_id: int,
    default_status: int = 200,
) -> bool | Coroutine[Any, Any, None]:
    """Handle streaming, Arrow, storage, buffered struct, or tuple native handler returns from drive_native_batch."""
    if isinstance(raw, _DIRECT_SUBMIT_TYPES):
        return _dispatch_special_return(raw, request_id, submit_response, status_code=default_status)
    if isinstance(raw, msgspec.Struct):
        if getattr(type(raw), "to_fastpath_tuple", None) is None:
            return False
    elif dataclasses.is_dataclass(raw):
        return False
    return _dispatch_special_return(raw, request_id, submit_response, status_code=default_status)
