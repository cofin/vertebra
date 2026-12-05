"""Vertebra request batch partitioning, pre-compiled parameter/DI extraction, and dispatch execution."""

from __future__ import annotations

import asyncio
import concurrent.futures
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
from typing import Annotated, Any, Final, Literal, Union, cast, get_args, get_origin, get_type_hints

import msgspec

from vertebra._vertebra import (
    STREAM_FLAG_ERROR,
    STREAM_FLAG_FINAL,
    STREAM_FLAG_HEADERS_SENT,
    STREAM_FLAG_STREAMING,
    GrpcResponseStream,
    Request,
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
)
from vertebra.server._exception_policy import (
    ExceptionDispatchContext,
    apply_before_send_async,
    apply_before_send_sync,
    handle_exception_async,
    handle_exception_sync,
)
from vertebra.server._fastpath import serialize_fastpath_special_result
from vertebra.storage._streaming import StreamingStorageResponse
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import encode_json_bytes

__all__ = (
    "BatchDispatchPlan",
    "HandlerSpec",
    "_DEFAULT_ASGI_BATCH_TIMEOUT_SECONDS",
    "_JSON_CONTENT_TYPE_COMPACT",
    "_MOUNT_HANDLER_MASK",
    "_MOUNT_INDEX_MASK",
    "_RAW_BUFFER_TYPES",
    "_REALTIME_HANDLER_ID",
    "_ZPAGES_HANDLER_ID",
    "_AsyncErrorStub",
    "_await_async_item",
    "_call_handler",
    "_guard_native_coro",
    "_handler_meta",
    "_is_potential_special_return",
    "_resolve_asgi_batch_timeout",
    "_resolve_handler_args",
    "_runs_before_send",
    "_schedule_coros",
    "_submit_coerced",
    "_try_submit_native_special_return",
    "build_error_response",
    "compile_handler_spec",
    "compile_handler_table",
    "dispatch_batch",
    "get_worker_executor",
    "partition_batch",
    "shutdown_worker_executor",
)

log = logging.getLogger(__name__)

_DEFAULT_ASGI_BATCH_TIMEOUT_SECONDS: float = 30.0
_UNSET_BATCH_TIMEOUT = object()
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
_FRAMEWORK_SEED_TYPES: frozenset[type[Any]] = frozenset({Request, Vertebra, State, SecurityContext, Principal})
_EMPTY_PARAM_MAP: MappingProxyType[str, Any] = MappingProxyType({})
_EMPTY_VALIDATED_PARAMS: MappingProxyType[ParamKey, Any] = MappingProxyType({})
_DEFAULT_EXCEPTION_CONTEXT: Final[ExceptionDispatchContext] = ExceptionDispatchContext()
_SYNTHETIC_NOT_FOUND: Final[NotFoundException] = NotFoundException()
_GUARD_DI_SCOPES: Final[frozenset[str]] = frozenset({"app", "request"})
_CONTEXT_CACHE_LIMIT: Final[int] = 512
_CONTEXT_CACHE: dict[tuple[int, int, int], tuple[Any, Any, Any, ExceptionDispatchContext]] = {}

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


def _compile_handler_spec_core(
    handler: Callable[..., Any],
    *,
    sync_to_thread: bool | None = None,
    route: Route | None = None,
    di_registry: DIRegistry | None = None,
    app_di_context: DIContext | None = None,
) -> HandlerSpec:
    """Compile the core parameter, DI, and guard execution spec prior to optional protocol wrappers."""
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

    bindings = (
        route_registry.resolve_callable_bindings(handler)
        if route_registry is not None
        else inspect_callable_bindings(handler)
    )
    params = tuple(b.name for b in bindings)
    has_params = bool(params)
    handler_is_async = inspect.iscoroutinefunction(handler)
    guard_plans, guard_param_decls, guard_di_keys = _compile_guard_plans(
        guards,
        bound_route=bound_route,
        route_registry=route_registry,
        path_param_names=path_param_names,
    )
    has_async_guards = any(gp.is_async for gp in guard_plans)
    guards_need_di_context = any(arg.kind == "di_context" for gp in guard_plans for arg in gp.args)
    route_exception_context = _build_route_exception_context(bound_route, attached_app_hooks)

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
    layer_parameters = bound_route.parameters if bound_route is not None else None
    all_param_decls: tuple[ParamDeclaration, ...] = (
        apply_layer_parameters(all_consumer_decls, layer_parameters) if layer_parameters else tuple(all_consumer_decls)
    )
    compiled_params: RequestParams | None = compile_request_params(all_param_decls) if all_param_decls else None
    needs_path_params = compiled_params is not None and compiled_params.needs_path

    guard_compiled_params: RequestParams | None = None
    deferred_compiled_params: RequestParams | None = None
    if guards and compiled_params is not None:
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
    resolved_sync_to_thread = (default_sync_to_thread if sync_to_thread is None else sync_to_thread) and (
        not effective_is_async
    )

    if not has_params and not guards and compiled_params is None:

        def _invoke_no_args(_request: Any, _h: Any = handler) -> Any:
            return _h()

        return HandlerSpec(
            has_params=False,
            is_async=effective_is_async,
            param_names=(),
            invoker=_invoke_no_args,
            sync_to_thread=resolved_sync_to_thread,
            status_code=status_code,
            exception_context=route_exception_context,
            arg_resolver=lambda _req: (),
        )

    if len(param_plans) == 1 and param_plans[0].kind == "request" and not guards and compiled_params is None:
        return HandlerSpec(
            has_params=True,
            is_async=effective_is_async,
            param_names=params,
            invoker=handler,
            sync_to_thread=resolved_sync_to_thread,
            status_code=status_code,
            exception_context=route_exception_context,
            arg_resolver=lambda req: (req,),
        )

    compiled_plans = tuple(param_plans)
    path_extractor = _compile_path_extractor(segments) if needs_path_params else None
    guard_path_extractor = (
        path_extractor if (guard_compiled_params is not None and guard_compiled_params.needs_path) else None
    )
    deferred_path_extractor = (
        path_extractor if (deferred_compiled_params is not None and deferred_compiled_params.needs_path) else None
    )
    seed_request = (
        route_registry is not None and Request in route_registry.providers and route_registry.providers[Request].is_seed
    )
    seed_principal = (
        route_registry is not None
        and Principal in route_registry.providers
        and route_registry.providers[Principal].is_seed
    )
    seed_security_context = (
        route_registry is not None
        and SecurityContext in route_registry.providers
        and route_registry.providers[SecurityContext].is_seed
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

    arg_resolver: Callable[[Any], tuple[Any, ...]] | None = None
    if not has_async_di and not has_gen_di:

        def _resolve_sync_args(
            request: Any,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _compiled_params: RequestParams | None = compiled_params,
            _read_path_params: Callable[[Any], dict[str, Any]] | None = path_extractor,
            _registry: DIRegistry | None = route_registry,
            _app_ctx: DIContext | None = bound_app_ctx,
            _req_scope_idx: int | None = req_scope_index,
            _handler_scope_idx: int | None = handler_scope_index,
            _has_di: bool = has_di_params,
            _can_fast: bool = can_use_sync_fast,
            _seed_req: bool = seed_request,
            _seed_prin: bool = seed_principal,
            _seed_sec: bool = seed_security_context,
        ) -> tuple[Any, ...]:
            path_map: Mapping[str, Any] = (
                _read_path_params(request) if _read_path_params is not None else _EMPTY_PARAM_MAP
            )
            validated: Mapping[ParamKey, Any] = (
                _compiled_params.extract_and_validate(request, path_map)
                if _compiled_params is not None
                else _EMPTY_VALIDATED_PARAMS
            )
            if not _has_di and not has_di_context_param or _registry is None:
                return tuple(_assemble_non_di_args(_plans, request, validated, _app_ctx))
            req_seeds = _build_request_seeds(
                request,
                seed_request=_seed_req,
                seed_principal=_seed_prin,
                seed_security_context=_seed_sec,
            )
            if _can_fast:
                return tuple(
                    _assemble_sync_fast_args(
                        _plans,
                        request,
                        validated,
                        _registry,
                        _app_ctx,
                        req_seeds,
                        _req_scope_idx,
                        _handler_scope_idx,
                    )
                )
            if _req_scope_idx is not None:
                with DIContext(
                    _registry,
                    "request",
                    parent=_app_ctx,
                    seeds=req_seeds,
                    request_params=validated,
                    scope_index=_req_scope_idx,
                    allow_lazy_seeds=True,
                ) as req_ctx:
                    if _handler_scope_idx is not None:
                        with DIContext(
                            _registry,
                            "handler",
                            parent=req_ctx,
                            scope_index=_handler_scope_idx,
                            allow_lazy_seeds=True,
                        ) as handler_ctx:
                            return tuple(_assemble_scoped_sync_args(_plans, request, validated, handler_ctx))
                    return tuple(_assemble_scoped_sync_args(_plans, request, validated, req_ctx))
            if _handler_scope_idx is not None:
                with DIContext(
                    _registry,
                    "handler",
                    parent=_app_ctx,
                    request_params=validated,
                    scope_index=_handler_scope_idx,
                    allow_lazy_seeds=True,
                ) as handler_ctx:
                    return tuple(_assemble_scoped_sync_args(_plans, request, validated, handler_ctx))
            return tuple(_assemble_non_di_args(_plans, request, validated, _app_ctx))

        arg_resolver = _resolve_sync_args

    if handler_is_async and not has_di_params and not has_di_context_param and not guards:

        def _invoke_async_no_di_flat(
            request: Any,
            _h: Any = handler,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _compiled_params: RequestParams | None = compiled_params,
            _read_path_params: Callable[[Any], dict[str, Any]] | None = path_extractor,
            _app_ctx: DIContext | None = bound_app_ctx,
        ) -> Any:
            path_map: Mapping[str, Any] = (
                _read_path_params(request) if _read_path_params is not None else _EMPTY_PARAM_MAP
            )
            validated: Mapping[ParamKey, Any] = (
                _compiled_params.extract_and_validate(request, path_map)
                if _compiled_params is not None
                else _EMPTY_VALIDATED_PARAMS
            )
            call_args = _assemble_non_di_args(_plans, request, validated, _app_ctx)
            return _h(*call_args)

        return HandlerSpec(
            has_params=has_params,
            is_async=True,
            param_names=params,
            invoker=_invoke_async_no_di_flat,
            sync_to_thread=False,
            status_code=status_code,
            exception_context=route_exception_context,
            arg_resolver=arg_resolver,
        )

    if not effective_is_async and can_use_sync_fast:

        def _invoke_sync_fast(
            request: Any,
            _h: Any = handler,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _compiled_params: RequestParams | None = compiled_params,
            _guard_params: RequestParams | None = guard_compiled_params,
            _deferred_params: RequestParams | None = deferred_compiled_params,
            _read_path_params: Callable[[Any], dict[str, Any]] | None = path_extractor,
            _read_guard_path: Callable[[Any], dict[str, Any]] | None = guard_path_extractor,
            _read_deferred_path: Callable[[Any], dict[str, Any]] | None = deferred_path_extractor,
            _guards: tuple[_GuardPlan, ...] = guard_plans,
            _registry: DIRegistry | None = route_registry,
            _app_ctx: DIContext | None = bound_app_ctx,
            _req_scope_idx: int | None = req_scope_index,
            _handler_scope_idx: int | None = handler_scope_index,
            _has_di: bool = has_di_params,
            _seed_req: bool = seed_request,
            _seed_prin: bool = seed_principal,
            _seed_sec: bool = seed_security_context,
        ) -> Any:
            if _guards:
                try:
                    cached_path: Mapping[str, Any] | None = None
                    if _guard_params is not None:
                        cached_path = _read_guard_path(request) if _read_guard_path is not None else _EMPTY_PARAM_MAP
                        guard_validated: dict[ParamKey, Any] = _guard_params.extract_and_validate(request, cached_path)
                    else:
                        guard_validated = {}
                    _enforce_guards_sync(_guards, request, None, guard_validated, _app_ctx)
                    if _deferred_params is not None:
                        if cached_path is None:
                            cached_path = (
                                _read_deferred_path(request) if _read_deferred_path is not None else _EMPTY_PARAM_MAP
                            )
                        deferred_validated = _deferred_params.extract_and_validate(request, cached_path)
                        if guard_validated:
                            validated: Mapping[ParamKey, Any] = {**guard_validated, **deferred_validated}
                        else:
                            validated = deferred_validated
                    else:
                        validated = guard_validated if guard_validated else _EMPTY_VALIDATED_PARAMS
                    if not _has_di or _registry is None:
                        call_args = _assemble_non_di_args(_plans, request, validated, _app_ctx)
                        return _h(*call_args)
                    req_seeds = _build_request_seeds(
                        request,
                        seed_request=_seed_req,
                        seed_principal=_seed_prin,
                        seed_security_context=_seed_sec,
                    )
                    call_args = _assemble_sync_fast_args(
                        _plans,
                        request,
                        validated,
                        _registry,
                        _app_ctx,
                        req_seeds,
                        _req_scope_idx,
                        _handler_scope_idx,
                    )
                    return _h(*call_args)
                finally:
                    _close_request_uploads_sync(request)

            path_map: Mapping[str, Any] = (
                _read_path_params(request) if _read_path_params is not None else _EMPTY_PARAM_MAP
            )
            validated = (
                _compiled_params.extract_and_validate(request, path_map)
                if _compiled_params is not None
                else _EMPTY_VALIDATED_PARAMS
            )
            if not _has_di or _registry is None:
                call_args = _assemble_non_di_args(_plans, request, validated, _app_ctx)
                return _h(*call_args)
            req_seeds = _build_request_seeds(
                request,
                seed_request=_seed_req,
                seed_principal=_seed_prin,
                seed_security_context=_seed_sec,
            )
            call_args = _assemble_sync_fast_args(
                _plans,
                request,
                validated,
                _registry,
                _app_ctx,
                req_seeds,
                _req_scope_idx,
                _handler_scope_idx,
            )
            return _h(*call_args)

        return HandlerSpec(
            has_params=has_params,
            is_async=False,
            param_names=params,
            invoker=_invoke_sync_fast,
            sync_to_thread=resolved_sync_to_thread,
            status_code=status_code,
            exception_context=route_exception_context,
            arg_resolver=arg_resolver,
        )

    if not effective_is_async:

        def _invoke_sync_scoped(
            request: Any,
            _h: Any = handler,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _compiled_params: RequestParams | None = compiled_params,
            _guard_params: RequestParams | None = guard_compiled_params,
            _deferred_params: RequestParams | None = deferred_compiled_params,
            _read_path_params: Callable[[Any], dict[str, Any]] | None = path_extractor,
            _read_guard_path: Callable[[Any], dict[str, Any]] | None = guard_path_extractor,
            _read_deferred_path: Callable[[Any], dict[str, Any]] | None = deferred_path_extractor,
            _guards: tuple[_GuardPlan, ...] = guard_plans,
            _registry: DIRegistry | None = route_registry,
            _app_ctx: DIContext | None = bound_app_ctx,
            _req_scope_idx: int | None = req_scope_index,
            _handler_scope_idx: int | None = handler_scope_index,
            _seed_req: bool = seed_request,
            _seed_prin: bool = seed_principal,
            _seed_sec: bool = seed_security_context,
        ) -> Any:
            try:
                cached_path: Mapping[str, Any] | None = None
                if _guards:
                    if _guard_params is not None:
                        cached_path = _read_guard_path(request) if _read_guard_path is not None else _EMPTY_PARAM_MAP
                        validated: dict[ParamKey, Any] = _guard_params.extract_and_validate(request, cached_path)
                    else:
                        validated = {}
                elif _compiled_params is not None:
                    cached_path = _read_path_params(request) if _read_path_params is not None else _EMPTY_PARAM_MAP
                    validated = _compiled_params.extract_and_validate(request, cached_path)
                else:
                    validated = {}

                if _registry is None:
                    if _guards:
                        _enforce_guards_sync(_guards, request, None, validated, _app_ctx)
                        if _deferred_params is not None:
                            if cached_path is None:
                                cached_path = (
                                    _read_deferred_path(request)
                                    if _read_deferred_path is not None
                                    else _EMPTY_PARAM_MAP
                                )
                            validated.update(_deferred_params.extract_and_validate(request, cached_path))
                    call_args = _assemble_non_di_args(_plans, request, validated, _app_ctx)
                    return _h(*call_args)

                req_seeds = _build_request_seeds(
                    request,
                    seed_request=_seed_req,
                    seed_principal=_seed_prin,
                    seed_security_context=_seed_sec,
                )
                if _req_scope_idx is not None:
                    with DIContext(
                        _registry,
                        "request",
                        parent=_app_ctx,
                        seeds=req_seeds,
                        request_params=validated,
                        scope_index=_req_scope_idx,
                        allow_lazy_seeds=True,
                    ) as req_ctx:
                        if _guards:
                            _enforce_guards_sync(_guards, request, req_ctx, validated, _app_ctx)
                            _seed_post_guard_request_attrs(
                                req_ctx,
                                request,
                                seed_principal=_seed_prin,
                                seed_security_context=_seed_sec,
                            )
                            if _deferred_params is not None:
                                if cached_path is None:
                                    cached_path = (
                                        _read_deferred_path(request)
                                        if _read_deferred_path is not None
                                        else _EMPTY_PARAM_MAP
                                    )
                                deferred_vals = _deferred_params.extract_and_validate(request, cached_path)
                                validated.update(deferred_vals)
                                req_ctx.update_request_params(deferred_vals)
                        if _handler_scope_idx is not None:
                            with DIContext(
                                _registry,
                                "handler",
                                parent=req_ctx,
                                scope_index=_handler_scope_idx,
                                allow_lazy_seeds=True,
                            ) as handler_ctx:
                                call_args = _assemble_scoped_sync_args(_plans, request, validated, handler_ctx)
                                return _h(*call_args)
                        call_args = _assemble_scoped_sync_args(_plans, request, validated, req_ctx)
                        return _h(*call_args)

                if _guards:
                    _enforce_guards_sync(_guards, request, _app_ctx, validated, _app_ctx)
                    if _deferred_params is not None:
                        if cached_path is None:
                            cached_path = (
                                _read_deferred_path(request) if _read_deferred_path is not None else _EMPTY_PARAM_MAP
                            )
                        validated.update(_deferred_params.extract_and_validate(request, cached_path))
                if _handler_scope_idx is not None:
                    with DIContext(
                        _registry,
                        "handler",
                        parent=_app_ctx,
                        request_params=validated,
                        scope_index=_handler_scope_idx,
                        allow_lazy_seeds=True,
                    ) as handler_ctx:
                        call_args = _assemble_scoped_sync_args(_plans, request, validated, handler_ctx)
                        return _h(*call_args)
                call_args = _assemble_non_di_args(_plans, request, validated, _app_ctx)
                return _h(*call_args)
            finally:
                if _guards:
                    _close_request_uploads_sync(request)

        return HandlerSpec(
            has_params=has_params,
            is_async=False,
            param_names=params,
            invoker=_invoke_sync_scoped,
            sync_to_thread=resolved_sync_to_thread,
            status_code=status_code,
            exception_context=route_exception_context,
            arg_resolver=arg_resolver,
        )

    async def _invoke_compiled_async(
        request: Any,
        _h: Any = handler,
        _h_is_async: bool = handler_is_async,
        _plans: tuple[_ParamPlan, ...] = compiled_plans,
        _compiled_params: RequestParams | None = compiled_params,
        _guard_params: RequestParams | None = guard_compiled_params,
        _deferred_params: RequestParams | None = deferred_compiled_params,
        _read_path_params: Callable[[Any], dict[str, Any]] | None = path_extractor,
        _read_guard_path: Callable[[Any], dict[str, Any]] | None = guard_path_extractor,
        _read_deferred_path: Callable[[Any], dict[str, Any]] | None = deferred_path_extractor,
        _guards: tuple[_GuardPlan, ...] = guard_plans,
        _registry: DIRegistry | None = route_registry,
        _app_ctx: DIContext | None = bound_app_ctx,
        _req_scope_idx: int | None = req_scope_index,
        _handler_scope_idx: int | None = handler_scope_index,
        _seed_req: bool = seed_request,
        _seed_prin: bool = seed_principal,
        _seed_sec: bool = seed_security_context,
    ) -> Any:
        try:
            cached_path: Mapping[str, Any] | None = None
            if _guards:
                if _guard_params is not None:
                    cached_path = _read_guard_path(request) if _read_guard_path is not None else _EMPTY_PARAM_MAP
                    validated: dict[ParamKey, Any] = _guard_params.extract_and_validate(request, cached_path)
                else:
                    validated = {}
            elif _compiled_params is not None:
                cached_path = _read_path_params(request) if _read_path_params is not None else _EMPTY_PARAM_MAP
                validated = _compiled_params.extract_and_validate(request, cached_path)
            else:
                validated = {}

            if _registry is None:
                if _guards:
                    await _enforce_guards_async(_guards, request, None, validated, _app_ctx)
                    if _deferred_params is not None:
                        if cached_path is None:
                            cached_path = (
                                _read_deferred_path(request) if _read_deferred_path is not None else _EMPTY_PARAM_MAP
                            )
                        validated.update(_deferred_params.extract_and_validate(request, cached_path))
                call_args = _assemble_non_di_args(_plans, request, validated, _app_ctx)
                result = _h(*call_args)
                return await result if _h_is_async or inspect.isawaitable(result) else result

            req_seeds = _build_request_seeds(
                request,
                seed_request=_seed_req,
                seed_principal=_seed_prin,
                seed_security_context=_seed_sec,
            )
            if _req_scope_idx is not None:
                async with DIContext(
                    _registry,
                    "request",
                    parent=_app_ctx,
                    seeds=req_seeds,
                    request_params=validated,
                    scope_index=_req_scope_idx,
                    allow_lazy_seeds=True,
                ) as req_ctx:
                    if _guards:
                        await _enforce_guards_async(_guards, request, req_ctx, validated, _app_ctx)
                        _seed_post_guard_request_attrs(
                            req_ctx,
                            request,
                            seed_principal=_seed_prin,
                            seed_security_context=_seed_sec,
                        )
                        if _deferred_params is not None:
                            if cached_path is None:
                                cached_path = (
                                    _read_deferred_path(request)
                                    if _read_deferred_path is not None
                                    else _EMPTY_PARAM_MAP
                                )
                            deferred_vals = _deferred_params.extract_and_validate(request, cached_path)
                            validated.update(deferred_vals)
                            req_ctx.update_request_params(deferred_vals)
                    if _handler_scope_idx is not None:
                        async with DIContext(
                            _registry,
                            "handler",
                            parent=req_ctx,
                            scope_index=_handler_scope_idx,
                            allow_lazy_seeds=True,
                        ) as handler_ctx:
                            call_args = await _assemble_scoped_async_args(_plans, request, validated, handler_ctx)
                            result = _h(*call_args)
                            return await result if _h_is_async or inspect.isawaitable(result) else result
                    call_args = await _assemble_scoped_async_args(_plans, request, validated, req_ctx)
                    result = _h(*call_args)
                    return await result if _h_is_async or inspect.isawaitable(result) else result

            if _guards:
                await _enforce_guards_async(_guards, request, _app_ctx, validated, _app_ctx)
                if _deferred_params is not None:
                    if cached_path is None:
                        cached_path = (
                            _read_deferred_path(request) if _read_deferred_path is not None else _EMPTY_PARAM_MAP
                        )
                    validated.update(_deferred_params.extract_and_validate(request, cached_path))
            if _handler_scope_idx is not None:
                async with DIContext(
                    _registry,
                    "handler",
                    parent=_app_ctx,
                    request_params=validated,
                    scope_index=_handler_scope_idx,
                    allow_lazy_seeds=True,
                ) as handler_ctx:
                    call_args = await _assemble_scoped_async_args(_plans, request, validated, handler_ctx)
                    result = _h(*call_args)
                    return await result if _h_is_async or inspect.isawaitable(result) else result
            call_args = _assemble_non_di_args(_plans, request, validated, _app_ctx)
            result = _h(*call_args)
            return await result if _h_is_async or inspect.isawaitable(result) else result
        finally:
            if _guards:
                await _close_request_uploads_async(request)

    return HandlerSpec(
        has_params=has_params,
        is_async=True,
        param_names=params,
        invoker=_invoke_compiled_async,
        sync_to_thread=False,
        status_code=status_code,
        exception_context=route_exception_context,
        arg_resolver=arg_resolver,
    )


def compile_handler_table(handlers: Mapping[int, Callable[..., Any]]) -> dict[int, HandlerSpec]:
    """Pre-compile dispatch specs for all registered handler callables."""
    return {hid: (fn if isinstance(fn, HandlerSpec) else compile_handler_spec(fn)) for hid, fn in handlers.items()}


def _resolve_exception_context(
    base: ExceptionDispatchContext | None,
    error_handler: Callable[..., Any] | None,
    route_ctx: ExceptionDispatchContext | None,
) -> ExceptionDispatchContext:
    """Merge dispatch context, legacy error handler, and route context, memoized on object identity."""
    if error_handler is None and route_ctx is None:
        return base if base is not None else _DEFAULT_EXCEPTION_CONTEXT
    cache_key = (id(base), id(error_handler), id(route_ctx))
    cached = _CONTEXT_CACHE.get(cache_key)
    if cached is not None and cached[0] is base and cached[1] is error_handler and cached[2] is route_ctx:
        return cached[3]
    resolved = (
        (base if base is not None else _DEFAULT_EXCEPTION_CONTEXT)
        .with_overrides(error_handler=error_handler)
        .merge_route(route_ctx)
    )
    if len(_CONTEXT_CACHE) >= _CONTEXT_CACHE_LIMIT:
        _CONTEXT_CACHE.clear()
    _CONTEXT_CACHE[cache_key] = (base, error_handler, route_ctx, resolved)
    return resolved


def build_error_response(
    exc: Exception,
    request: Any,
    error_handler: Callable[..., Any] | None = None,
    vr_cls: Any = Response,
    *,
    exception_context: ExceptionDispatchContext | None = None,
) -> Any:
    """Build an error Response through the centralized exception policy."""
    resolved_ctx = _resolve_exception_context(exception_context, error_handler, None)
    return handle_exception_sync(exc, request, resolved_ctx, vr_cls=vr_cls, coerce_response=_coerce_response)


def _has_custom_not_found(ctx: ExceptionDispatchContext) -> bool:
    """Return True when unmatched requests need the exception policy instead of the raw 404 fast path."""
    return (
        bool(ctx.before_send)
        or bool(ctx.after_exception)
        or get_exception_handler(ctx.exception_handlers, _SYNTHETIC_NOT_FOUND) is not None
    )


def _materialize_response(raw: Any, request_id: int, vr_cls: Any, status_code: int) -> Any:
    """Turn a handler return value into a Response carrying the headers the raw fast path would send."""
    if isinstance(raw, (*_RAW_BUFFER_TYPES, str, vr_cls)) or _is_potential_special_return(raw):
        return _coerce_response(raw, request_id, vr_cls, status_code=status_code)
    return vr_cls(
        status=status_code,
        body=encode_json_bytes(raw),
        headers=[("content-type", "application/json")],
        request_id=request_id,
    )


def _run_before_send_sync(response: Any, request: Any, ctx: ExceptionDispatchContext, vr_cls: Any) -> Any:
    """Run before_send hooks on a successful response, routing hook failures through the exception policy."""
    try:
        return apply_before_send_sync(response, request, ctx.before_send, vr_cls=vr_cls)
    except Exception as exc:
        return handle_exception_sync(
            exc,
            request,
            ctx,
            vr_cls=vr_cls,
            coerce_response=_coerce_response,
            run_before_send=False,
        )


async def _run_before_send_async(response: Any, request: Any, ctx: ExceptionDispatchContext, vr_cls: Any) -> Any:
    """Await before_send hooks on a successful response, routing hook failures through the exception policy."""
    try:
        return await apply_before_send_async(response, request, ctx.before_send, vr_cls=vr_cls)
    except Exception as exc:
        return await handle_exception_async(
            exc,
            request,
            ctx,
            vr_cls=vr_cls,
            coerce_response=_coerce_response,
            run_before_send=False,
        )


async def _submit_before_send_async(
    response: Any,
    request: Any,
    ctx: ExceptionDispatchContext,
    vr_cls: Any,
    submit: Callable[[Any], None],
) -> None:
    """Await before_send hooks and submit the resulting response."""
    submit(await _run_before_send_async(response, request, ctx, vr_cls))


def _submit_with_before_send(
    raw: Any,
    request: Any,
    request_id: int,
    status_code: int,
    ctx: ExceptionDispatchContext,
    vr_cls: Any,
    submit: Callable[[Any], None],
    scheduler: Any,
) -> None:
    """Materialize a successful response, run before_send inline or on the scheduler, and submit it."""
    response = _materialize_response(raw, request_id, vr_cls, status_code)
    if ctx.has_async_before_send and scheduler is not None:
        _schedule_coros(scheduler, [_submit_before_send_async(response, request, ctx, vr_cls, submit)])
        return
    submit(_run_before_send_sync(response, request, ctx, vr_cls))


async def _submit_exception_async(
    exc: Exception,
    request: Any,
    ctx: ExceptionDispatchContext,
    vr_cls: Any,
    submit: Callable[[Any], None],
) -> None:
    """Resolve an exception through the async exception policy and submit the resulting response."""
    submit(await handle_exception_async(exc, request, ctx, vr_cls=vr_cls, coerce_response=_coerce_response))


def _submit_exception(
    exc: Exception,
    request: Any,
    ctx: ExceptionDispatchContext,
    vr_cls: Any,
    submit: Callable[[Any], None],
    scheduler: Any,
) -> None:
    """Submit the policy response for an exception, scheduling async handlers and hooks when configured."""
    if ctx.has_async_exception_hooks and scheduler is not None:
        _schedule_coros(scheduler, [_submit_exception_async(exc, request, ctx, vr_cls, submit)])
        return
    submit(handle_exception_sync(exc, request, ctx, vr_cls=vr_cls, coerce_response=_coerce_response))


async def _guard_native_coro(
    coro: Any,
    stub: _AsyncErrorStub,
    ctx: ExceptionDispatchContext,
    vr_cls: Any = Response,
) -> Any:
    """Await a native-batch handler coroutine, converting exceptions into policy responses."""
    try:
        return await coro
    except Exception as exc:
        return await handle_exception_async(exc, stub, ctx, vr_cls=vr_cls)


def _coerce_response(raw: Any, request_id: int, vr_cls: Any, *, status_code: int = 200) -> Any:
    """Turn a handler return value into a Response object."""
    if isinstance(raw, vr_cls):
        if getattr(raw, "request_id", 0) == 0:
            raw.request_id = request_id
        return raw
    if isinstance(raw, bytes):
        body = raw
    elif isinstance(raw, bytearray | memoryview):
        if vr_cls is Response:
            return Response.from_buffer(status_code, raw, None, request_id)
        body = bytes(raw)
    elif isinstance(raw, str):
        body = raw.encode("utf-8")
    else:
        unary_tuple = _extract_unary_tuple_response(raw)
        if unary_tuple is not None:
            tup_status, tup_headers, tup_body = unary_tuple
            return vr_cls(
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
            return vr_cls(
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
                if vr_cls is Response:
                    return Response.from_buffer(sp_status, sp_body, sp_str_headers, request_id)
                return vr_cls(status=sp_status, body=bytes(sp_body), headers=sp_str_headers, request_id=request_id)
            return vr_cls(status=sp_status, body=sp_body, headers=sp_str_headers, request_id=request_id)
        body = encode_json_bytes(raw)
    return vr_cls(status=status_code, body=body, request_id=request_id)


def _direct_submit_status(raw: Any, default_status: int) -> int:
    """Resolve the HTTP status code for a streaming, Arrow, storage, or tuple direct-submit response."""
    if isinstance(raw, tuple) and len(raw) >= 2 and isinstance(raw[0], int):
        return raw[0]
    for attr in ("status_code", "status"):
        val = getattr(raw, attr, None)
        if isinstance(val, int):
            return val
    return default_status


def _notify_direct_submit(ctx: ExceptionDispatchContext, request: Any, status_code: int) -> None:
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
    vr_cls: Any,
    submit: Callable[[Any], None],
    submit_raw: Callable[..., None] | None = None,
    *,
    status_code: int = 200,
    scheduler: Any = None,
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
    if isinstance(raw, vr_cls):
        if getattr(raw, "request_id", 0) == 0:
            raw.request_id = request_id
        submit(raw)
        if on_complete is not None:
            on_complete()
        return

    special_outcome = _dispatch_special_return(
        raw,
        request_id,
        vr_cls,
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
        _spawn_tracked_task(running_loop, target_coro)
        return

    if submit_raw is not None:
        submit_raw(request_id, status_code, encode_json_bytes(raw), _JSON_CONTENT_TYPE_COMPACT)
        if on_complete is not None:
            on_complete()
        return

    submit(_coerce_response(raw, request_id, vr_cls, status_code=status_code))
    if on_complete is not None:
        on_complete()


def _invoke_sync_handler(
    spec: HandlerSpec,
    request: Any,
    error_handler: Callable[..., Any] | None = None,
    vr_cls: Any = Response,
    *,
    exception_context: ExceptionDispatchContext | None = None,
) -> Any:
    """Invoke a synchronous handler and return a coerced Response or policy error Response."""
    ctx = _resolve_exception_context(exception_context, error_handler, spec.exception_context)
    try:
        raw = spec.invoker(request)
        response = _coerce_response(raw, getattr(request, "request_id", 0), vr_cls, status_code=spec.status_code)
    except Exception as exc:
        return handle_exception_sync(exc, request, ctx, vr_cls=vr_cls, coerce_response=_coerce_response)
    if ctx.before_send:
        return _run_before_send_sync(response, request, ctx, vr_cls)
    return response


async def _invoke_async_handler(
    spec: HandlerSpec,
    request: Any,
    error_handler: Callable[..., Any] | None = None,
    vr_cls: Any = Response,
    *,
    exception_context: ExceptionDispatchContext | None = None,
) -> Any:
    """Invoke an asynchronous handler and return a coerced Response or policy error Response."""
    req_id = getattr(request, "request_id", 0)
    ctx = _resolve_exception_context(exception_context, error_handler, spec.exception_context)
    try:
        raw = await spec.invoker(request)
        response = await _coerce_async_result(raw, req_id, vr_cls, spec.status_code)
    except Exception as exc:
        return await handle_exception_async(exc, request, ctx, vr_cls=vr_cls, coerce_response=_coerce_response)
    if ctx.before_send:
        return await _run_before_send_async(response, request, ctx, vr_cls)
    return response


async def _coerce_async_result(raw: Any, req_id: int, vr_cls: Any, status_code: int) -> Any:
    """Coerce an awaited handler result into a Response, collecting async storage and stream bodies."""
    if _is_async_storage_response(raw):
        sp_status, sp_headers, sp_body = await raw.to_async_fastpath_tuple()
        sp_str_headers = _to_str_header_pairs(list(sp_headers)) if sp_headers else None
        if isinstance(sp_body, memoryview) and vr_cls is Response:
            return Response.from_buffer(sp_status, sp_body, sp_str_headers, req_id)
        return vr_cls(
            status=sp_status,
            body=bytes(sp_body) if isinstance(sp_body, memoryview) else sp_body,
            headers=sp_str_headers,
            request_id=req_id,
        )
    stream_match = _extract_streaming_response(raw, default_status=status_code)
    if stream_match is not None:
        st_status, st_byte_headers, st_body = stream_match
        str_headers = _to_str_header_pairs(st_byte_headers)
        if isinstance(st_body, AsyncIterable):
            collected = await _collect_async_stream_bytes(st_body)
        else:
            collected = _collect_sync_stream_bytes(st_body)
        return vr_cls(
            status=st_status,
            body=collected,
            headers=str_headers or None,
            request_id=req_id,
        )
    return _coerce_response(raw, req_id, vr_cls, status_code=status_code)


async def _await_async_item(
    coro: Coroutine[Any, Any, Any],
    request_id: int,
    err_target: Any,
    error_handler: Callable[..., Any] | None,
    vr_cls: Any,
    active_submit: Callable[[Any], None],
    active_submit_raw: Callable[..., None] | None,
    status_code: int = 200,
    stream_submitter: Callable[..., None] | None = None,
    exception_context: ExceptionDispatchContext | None = None,
) -> None:
    """Await a pre-invoked handler coroutine and submit its response or policy error response."""
    ctx = _resolve_exception_context(exception_context, error_handler, None)
    try:
        raw = await coro
        if ctx.before_send and _runs_before_send(raw, vr_cls):
            response = _materialize_response(raw, request_id, vr_cls, status_code)
            active_submit(await _run_before_send_async(response, err_target, ctx, vr_cls))
            return
        if active_submit_raw is not None:
            if isinstance(raw, _RAW_BUFFER_TYPES):
                active_submit_raw(request_id, status_code, raw)
                return
            if isinstance(raw, str):
                active_submit_raw(request_id, status_code, raw.encode("utf-8"))
                return
        if isinstance(raw, vr_cls):
            if getattr(raw, "request_id", 0) == 0:
                raw.request_id = request_id
            active_submit(raw)
            return
        special_outcome = _dispatch_special_return(
            raw,
            request_id,
            vr_cls,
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
        active_submit(_coerce_response(raw, request_id, vr_cls, status_code=status_code))
        if ctx.before_send:
            _notify_direct_submit(ctx, err_target, _direct_submit_status(raw, status_code))
    except Exception as exc:
        active_submit(
            await handle_exception_async(exc, err_target, ctx, vr_cls=vr_cls, coerce_response=_coerce_response)
        )


class BatchDispatchPlan(msgspec.Struct, frozen=True, gc=False):
    """Result of partitioning a batch into dispatch groups."""

    sync_native: list[tuple[int, Any, HandlerSpec]] = msgspec.field(default_factory=list)
    """Inline synchronous native handlers `(batch_index, request, spec)`."""
    sync_thread: list[tuple[int, Any, HandlerSpec]] = msgspec.field(default_factory=list)
    """Thread-pool offloaded synchronous handlers `(batch_index, request, spec)`."""
    async_native: list[tuple[int, Any, HandlerSpec]] = msgspec.field(default_factory=list)
    """Asynchronous native coroutine handlers `(batch_index, request, spec)`."""
    mounts: dict[str, list[tuple[int, Any]]] = msgspec.field(default_factory=dict)
    """Mounted ASGI/RSGI/WSGI sub-application requests keyed by mount path prefix."""
    unmatched: list[tuple[int, Any]] = msgspec.field(default_factory=list)
    """Requests with no matching route or mount `(batch_index, request)`."""


def partition_batch(
    batch: Any,
    handlers: Mapping[int, Any],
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
        handler_obj = get_handler(hid)
        if handler_obj is not None:
            spec = handler_obj if isinstance(handler_obj, HandlerSpec) else compile_handler_spec(handler_obj)
            if spec.is_async:
                async_native.append((idx, request, spec))
            elif spec.sync_to_thread:
                sync_thread.append((idx, request, spec))
            else:
                sync_native.append((idx, request, spec))
            continue

        if mount_count:
            if hid < 0:
                mount_idx = (-hid) - 1
                if 0 <= mount_idx < mount_count:
                    prefix = mount_runners[mount_idx][0]
                    mounts_map.setdefault(prefix, []).append((idx, request))
                    continue
            elif (hid & _MOUNT_HANDLER_MASK) == _MOUNT_HANDLER_MASK:
                mount_idx = hid & _MOUNT_INDEX_MASK
                if 0 <= mount_idx < mount_count:
                    prefix = mount_runners[mount_idx][0]
                    mounts_map.setdefault(prefix, []).append((idx, request))
                    continue

            path = getattr(request, "path", "")
            best_prefix: str | None = None
            best_len = -1
            for prefix, _adapter, _protocol in mount_runners:
                if not prefix:
                    if best_len < 0:
                        best_prefix = prefix
                        best_len = 0
                elif (path == prefix or path.startswith(f"{prefix}/")) and len(prefix) > best_len:
                    best_prefix = prefix
                    best_len = len(prefix)
            if best_prefix is not None:
                mounts_map.setdefault(best_prefix, []).append((idx, request))
                continue

        unmatched.append((idx, request))

    return plan


_BACKGROUND_STREAM_TASKS: set[asyncio.Task[Any]] = set()


def _spawn_tracked_task(
    loop: asyncio.AbstractEventLoop,
    coro: Coroutine[Any, Any, Any],
) -> asyncio.Task[Any]:
    """Create a background task on ``loop`` and retain a strong reference until completion."""
    task = loop.create_task(coro)
    _BACKGROUND_STREAM_TASKS.add(task)
    task.add_done_callback(_BACKGROUND_STREAM_TASKS.discard)
    return task


def _create_tasks_batch(loop: asyncio.AbstractEventLoop, coros: list[Coroutine[Any, Any, Any]]) -> None:
    """Create tracked tasks for a list of coroutines inside the target event loop."""
    for coro in coros:
        _spawn_tracked_task(loop, coro)


async def _gather_coros_inline(coros: list[Coroutine[Any, Any, Any]]) -> None:
    """Await a batch of coroutines inside an active event loop."""
    await asyncio.gather(*coros)


def _schedule_coros(scheduler: Any, coros: list[Coroutine[Any, Any, Any]]) -> None:
    """Schedule coroutines onto a loop or event loop pool with a single cross-thread wake."""
    if not coros:
        return
    if hasattr(scheduler, "spawn_batch"):
        scheduler.spawn_batch(coros)
    elif isinstance(scheduler, asyncio.AbstractEventLoop):
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is scheduler:
            _create_tasks_batch(scheduler, coros)
        elif not scheduler.is_running():
            scheduler.run_until_complete(_gather_coros_inline(coros))
        else:
            scheduler.call_soon_threadsafe(_create_tasks_batch, scheduler, coros)
    elif hasattr(scheduler, "primary_loop"):
        _schedule_coros(scheduler.primary_loop, coros)
    elif hasattr(scheduler, "loop"):
        _schedule_coros(scheduler.loop, coros)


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


def _dispatch_wsgi_concurrent(
    adapter: Any,
    entries: list[tuple[int, Any]],
    results: list[Any],
    vr_cls: Any,
    executor: ThreadPoolExecutor | None,
    exception_context: ExceptionDispatchContext | None = None,
) -> None:
    """Dispatch WSGI requests concurrently via a thread pool."""
    if len(entries) == 1:
        idx, request = entries[0]
        try:
            results[idx] = adapter(request)
        except Exception as exc:
            results[idx] = handle_exception_sync(
                exc, request, exception_context, vr_cls=vr_cls, coerce_response=_coerce_response
            )
        return

    pool = executor or get_worker_executor(max(32, len(entries)))
    indexed_futures = [(idx, req, pool.submit(adapter, req)) for idx, req in entries]
    for idx, req, fut in indexed_futures:
        try:
            results[idx] = fut.result()
        except Exception as exc:
            results[idx] = handle_exception_sync(
                exc, req, exception_context, vr_cls=vr_cls, coerce_response=_coerce_response
            )


def _handle_unmatched_buffered(
    request: Any,
    ctx: ExceptionDispatchContext,
    vr_cls: Any,
    loop: Any,
) -> Any:
    """Resolve an unmatched request through the exception policy in buffered dispatch."""
    if ctx.has_async_exception_hooks and isinstance(loop, asyncio.AbstractEventLoop) and not loop.is_running():
        return loop.run_until_complete(
            handle_exception_async(NotFoundException(), request, ctx, vr_cls=vr_cls, coerce_response=_coerce_response)
        )
    return handle_exception_sync(NotFoundException(), request, ctx, vr_cls=vr_cls, coerce_response=_coerce_response)


def dispatch_batch(
    partitioned: BatchDispatchPlan,
    handlers: Mapping[int, Any],
    mount_runners: Sequence[tuple[str, Any, str]],
    vr_cls: Any = Response,
    scheduler: Any = None,
    *,
    async_mode: bool = False,
    mount_lookup: dict[str, tuple[Any, str]] | None = None,
    submit: Callable[[Any], None] | None = None,
    submit_raw: Callable[..., None] | None = None,
    error_handler: Callable[..., Any] | None = None,
    executor: ThreadPoolExecutor | None = None,
    batch_timeout: float | None | object = _UNSET_BATCH_TIMEOUT,
    exception_context: ExceptionDispatchContext | None = None,
) -> list[Any] | None:
    """Dispatch a partitioned batch to native handlers and mounts."""
    _ = handlers
    loop = (
        scheduler.primary_loop
        if hasattr(scheduler, "primary_loop")
        else (scheduler.loop if hasattr(scheduler, "loop") else scheduler)
    )
    dispatch_ctx = _resolve_exception_context(exception_context, error_handler, None)

    if not async_mode:
        total = (
            len(partitioned.sync_native)
            + len(partitioned.sync_thread)
            + len(partitioned.async_native)
            + sum(len(v) for v in partitioned.mounts.values())
            + len(partitioned.unmatched)
        )
        results: list[Any] = [None] * total

        for idx, request, spec in partitioned.sync_native:
            results[idx] = _invoke_sync_handler(
                spec, request, error_handler, vr_cls, exception_context=exception_context
            )

        for idx, request, spec in partitioned.sync_thread:
            results[idx] = _invoke_sync_handler(
                spec, request, error_handler, vr_cls, exception_context=exception_context
            )

        if partitioned.async_native:
            coros = [
                _invoke_async_handler(spec, request, error_handler, vr_cls, exception_context=exception_context)
                for _idx, request, spec in partitioned.async_native
            ]
            if hasattr(scheduler, "schedule_batch"):
                resolved_batch_timeout: float | None = (
                    _resolve_asgi_batch_timeout()
                    if batch_timeout is _UNSET_BATCH_TIMEOUT
                    else cast("float | None", batch_timeout)
                )
                futures = scheduler.schedule_batch(coros)
                _done, not_done = concurrent.futures.wait(futures, timeout=resolved_batch_timeout)
                for fut in not_done:
                    fut.cancel()
                for (idx, _request, _spec), fut in zip(partitioned.async_native, futures, strict=True):
                    if fut in not_done:
                        results[idx] = vr_cls(
                            status=504,
                            body=b"Gateway Timeout",
                            request_id=getattr(_request, "request_id", 0),
                        )
                        continue
                    try:
                        results[idx] = fut.result()
                    except Exception as exc:
                        results[idx] = handle_exception_sync(
                            exc,
                            _request,
                            _resolve_exception_context(exception_context, error_handler, _spec.exception_context),
                            vr_cls=vr_cls,
                            coerce_response=_coerce_response,
                        )
            elif isinstance(loop, asyncio.AbstractEventLoop):
                for (idx, _request, _spec), coro in zip(partitioned.async_native, coros, strict=True):
                    try:
                        results[idx] = loop.run_until_complete(coro)
                    except Exception as exc:
                        results[idx] = handle_exception_sync(
                            exc,
                            _request,
                            _resolve_exception_context(exception_context, error_handler, _spec.exception_context),
                            vr_cls=vr_cls,
                            coerce_response=_coerce_response,
                        )

        if partitioned.mounts:
            resolved_lookup = mount_lookup or {
                prefix: (adapter, protocol) for prefix, adapter, protocol in mount_runners
            }
            for prefix, entries in partitioned.mounts.items():
                adapter, protocol = resolved_lookup[prefix]
                if protocol == "asgi":
                    requests_list = [req for _idx, req in entries]
                    responses = adapter(requests_list)
                    for (idx, request), resp in zip(entries, responses, strict=True):
                        results[idx] = vr_cls(
                            status=resp.status,
                            body=bytes(resp.body),
                            headers=getattr(resp, "headers", []),
                            request_id=request.request_id,
                        )
                elif protocol == "rsgi":
                    for idx, request in entries:
                        coro = (
                            adapter.run_single(request)
                            if hasattr(adapter, "run_single")
                            else adapter.handle_request(request)
                        )
                        if hasattr(scheduler, "schedule"):
                            resp = scheduler.schedule(coro).result()
                        elif isinstance(loop, asyncio.AbstractEventLoop) and loop.is_running():
                            resp = asyncio.run_coroutine_threadsafe(coro, loop).result()
                        elif isinstance(loop, asyncio.AbstractEventLoop):
                            resp = loop.run_until_complete(coro)
                        else:
                            resp = asyncio.run(coro)
                        results[idx] = _coerce_response(resp, request.request_id, vr_cls)
                elif protocol == "wsgi":
                    _dispatch_wsgi_concurrent(adapter, entries, results, vr_cls, executor, dispatch_ctx)

        if partitioned.unmatched:
            custom_not_found = _has_custom_not_found(dispatch_ctx)
            for idx, request in partitioned.unmatched:
                if custom_not_found:
                    results[idx] = _handle_unmatched_buffered(request, dispatch_ctx, vr_cls, loop)
                    continue
                req_id = getattr(request, "request_id", 0)
                if hasattr(vr_cls, "error"):
                    try:
                        results[idx] = vr_cls.error(404, req_id)
                        continue
                    except Exception:
                        pass
                results[idx] = vr_cls(status=404, body=b"not found", request_id=req_id)

        return results

    active_submit = submit or submit_response
    active_submit_raw = submit_raw if submit_raw is not None else (submit_response_raw if submit is None else None)
    use_native_batch_submit = (submit is None or submit is submit_response) and (
        submit_raw is None or submit_raw is submit_response_raw
    )
    raw_batch: list[tuple[int, int, Any] | tuple[int, int, Any, bytes]] = []
    active_scheduler = scheduler or loop

    if partitioned.sync_native:
        if use_native_batch_submit:
            append_raw = raw_batch.append
            for _idx, request, spec in partitioned.sync_native:
                req_id = getattr(request, "request_id", 0)
                status = spec.status_code
                route_ctx = spec.exception_context
                effective_ctx = (
                    dispatch_ctx
                    if route_ctx is None
                    else _resolve_exception_context(exception_context, error_handler, route_ctx)
                )
                try:
                    raw = spec.invoker(request)
                    if effective_ctx.before_send and _runs_before_send(raw, vr_cls):
                        _submit_with_before_send(
                            raw, request, req_id, status, effective_ctx, vr_cls, active_submit, active_scheduler
                        )
                    elif isinstance(raw, _RAW_BUFFER_TYPES):
                        append_raw((req_id, status, raw))
                    elif isinstance(raw, str):
                        append_raw((req_id, status, raw.encode("utf-8")))
                    elif isinstance(raw, vr_cls):
                        if getattr(raw, "request_id", 0) == 0:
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
                            vr_cls,
                            active_submit,
                            active_submit_raw,
                            status_code=status,
                            scheduler=active_scheduler,
                            on_complete=direct_complete,
                        )
                    else:
                        append_raw((req_id, status, encode_json_bytes(raw), _JSON_CONTENT_TYPE_COMPACT))
                except Exception as exc:
                    _submit_exception(exc, request, effective_ctx, vr_cls, active_submit, active_scheduler)
        else:
            for _idx, request, spec in partitioned.sync_native:
                req_id = getattr(request, "request_id", 0)
                route_ctx = spec.exception_context
                effective_ctx = (
                    dispatch_ctx
                    if route_ctx is None
                    else _resolve_exception_context(exception_context, error_handler, route_ctx)
                )
                try:
                    raw = spec.invoker(request)
                    if effective_ctx.before_send and _runs_before_send(raw, vr_cls):
                        _submit_with_before_send(
                            raw,
                            request,
                            req_id,
                            spec.status_code,
                            effective_ctx,
                            vr_cls,
                            active_submit,
                            active_scheduler,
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
                            vr_cls,
                            active_submit,
                            active_submit_raw,
                            status_code=spec.status_code,
                            scheduler=active_scheduler,
                            on_complete=direct_complete,
                        )
                except Exception as exc:
                    _submit_exception(exc, request, effective_ctx, vr_cls, active_submit, active_scheduler)

    if partitioned.sync_thread:
        active_exec = executor or get_worker_executor()
        for _idx, request, spec in partitioned.sync_thread:
            route_ctx = spec.exception_context
            thread_ctx = (
                dispatch_ctx
                if route_ctx is None
                else _resolve_exception_context(exception_context, error_handler, route_ctx)
            )

            def _dispatch_sync_item(
                req: Any = request,
                s: HandlerSpec = spec,
                ctx: ExceptionDispatchContext = thread_ctx,
            ) -> None:
                req_id = getattr(req, "request_id", 0)
                try:
                    raw = s.invoker(req)
                    if ctx.before_send and _runs_before_send(raw, vr_cls):
                        _submit_with_before_send(
                            raw, req, req_id, s.status_code, ctx, vr_cls, active_submit, active_scheduler
                        )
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
                            vr_cls,
                            active_submit,
                            active_submit_raw,
                            status_code=s.status_code,
                            scheduler=active_scheduler,
                            on_complete=direct_complete,
                        )
                except Exception as exc:
                    _submit_exception(exc, req, ctx, vr_cls, active_submit, active_scheduler)

            active_exec.submit(_dispatch_sync_item)

    if partitioned.async_native:
        native_eligible = use_native_batch_submit and error_handler is None and getattr(scheduler, "size", 1) == 1
        native_items: list[tuple[int, Any, int]] = []
        async_coros: list[Coroutine[Any, Any, None]] = []
        for _idx, request, spec in partitioned.async_native:
            req_id = getattr(request, "request_id", 0)
            route_ctx = spec.exception_context
            effective_ctx = (
                dispatch_ctx
                if route_ctx is None
                else _resolve_exception_context(exception_context, error_handler, route_ctx)
            )
            try:
                coro = spec.invoker(request)
            except Exception as exc:
                _submit_exception(exc, request, effective_ctx, vr_cls, active_submit, active_scheduler)
                continue
            has_custom_pipeline = effective_ctx.has_custom_pipeline
            if native_eligible and not has_custom_pipeline:
                stub = _AsyncErrorStub(req_id, getattr(request, "method", "-"), getattr(request, "path", "-"))
                native_items.append((req_id, _guard_native_coro(coro, stub, effective_ctx, vr_cls), spec.status_code))
                continue
            err_target = (
                request
                if has_custom_pipeline
                else _AsyncErrorStub(req_id, getattr(request, "method", "-"), getattr(request, "path", "-"))
            )
            async_coros.append(
                _await_async_item(
                    coro,
                    req_id,
                    err_target,
                    None,
                    vr_cls,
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
                loop_obj=loop if isinstance(loop, asyncio.AbstractEventLoop) else None,
            )
        if async_coros:
            _schedule_coros(active_scheduler, async_coros)

    if partitioned.mounts:
        resolved_lookup = mount_lookup or {prefix: (adapter, protocol) for prefix, adapter, protocol in mount_runners}
        for prefix, entries in partitioned.mounts.items():
            adapter, protocol = resolved_lookup[prefix]
            if protocol == "asgi":
                adapter.spawn_batch([req for _idx, req in entries])
            elif protocol == "rsgi":
                if use_native_batch_submit and hasattr(adapter, "spawn_batch"):
                    target_loop = scheduler.next_loop() if hasattr(scheduler, "next_loop") else loop
                    adapter.spawn_batch(
                        [req for _idx, req in entries],
                        loop=target_loop if isinstance(target_loop, asyncio.AbstractEventLoop) else None,
                    )
                else:
                    rsgi_coros: list[Coroutine[Any, Any, None]] = []
                    for _idx, request in entries:

                        async def _dispatch_rsgi_item(
                            req: Any = request,
                            a: Any = adapter,
                        ) -> None:
                            try:
                                coro = a.run_single(req) if hasattr(a, "run_single") else a.handle_request(req)
                                raw = await coro
                                _submit_coerced(
                                    raw, getattr(req, "request_id", 0), vr_cls, active_submit, active_submit_raw
                                )
                            except Exception as exc:
                                active_submit(
                                    await handle_exception_async(
                                        exc, req, dispatch_ctx, vr_cls=vr_cls, coerce_response=_coerce_response
                                    )
                                )

                        rsgi_coros.append(_dispatch_rsgi_item())

                    _schedule_coros(active_scheduler, rsgi_coros)
            elif protocol == "wsgi":
                if use_native_batch_submit and hasattr(adapter, "spawn_batch"):
                    adapter.spawn_batch([req for _idx, req in entries])
                elif executor is not None:
                    for _idx, request in entries:

                        def _dispatch_wsgi_item(req: Any = request, a: Any = adapter) -> None:
                            try:
                                resp = a(req)
                                active_submit(resp)
                            except Exception as exc:
                                active_submit(
                                    handle_exception_sync(
                                        exc, req, dispatch_ctx, vr_cls=vr_cls, coerce_response=_coerce_response
                                    )
                                )

                        executor.submit(_dispatch_wsgi_item)
                else:
                    for _idx, request in entries:
                        try:
                            resp = adapter(request)
                            active_submit(resp)
                        except Exception as exc:
                            active_submit(
                                handle_exception_sync(
                                    exc, request, dispatch_ctx, vr_cls=vr_cls, coerce_response=_coerce_response
                                )
                            )

    if partitioned.unmatched:
        if _has_custom_not_found(dispatch_ctx):
            for _idx, request in partitioned.unmatched:
                _submit_exception(NotFoundException(), request, dispatch_ctx, vr_cls, active_submit, active_scheduler)
        elif use_native_batch_submit:
            for _idx, request in partitioned.unmatched:
                raw_batch.append((getattr(request, "request_id", 0), 404, b"not found"))
        else:
            for _idx, request in partitioned.unmatched:
                req_id = getattr(request, "request_id", 0)
                if active_submit_raw is not None:
                    active_submit_raw(req_id, 404, b"not found")
                elif hasattr(vr_cls, "error"):
                    try:
                        active_submit(vr_cls.error(404, req_id))
                    except Exception:
                        active_submit(vr_cls(status=404, body=b"not found", request_id=req_id))
                else:
                    active_submit(vr_cls(status=404, body=b"not found", request_id=req_id))

    if raw_batch:
        submit_batch_raw(raw_batch)

    return None


def _handler_meta(handler: Any) -> tuple[bool, bool]:
    """Return has_params and is_async flags for a handler."""
    spec = compile_handler_spec(handler)
    return spec.has_params, spec.is_async


def _resolve_handler_args(handler: Any, request: Any) -> tuple[Any, ...]:
    """Resolve handler argument tuple for a request."""
    spec = handler if isinstance(handler, HandlerSpec) else compile_handler_spec(handler)
    if not spec.param_names:
        return ()
    if spec.arg_resolver is not None:
        return spec.arg_resolver(request)
    msg = f"Cannot synchronously resolve arguments for handler with parameters {spec.param_names!r}"
    raise DIScopeError(msg)


def _call_handler(handler: Any, request: Any, *, loop: asyncio.AbstractEventLoop | None = None) -> Any:
    """Call a handler with parameter resolution."""
    spec = handler if isinstance(handler, HandlerSpec) else compile_handler_spec(handler)
    result = spec.invoker(request)
    if spec.is_async:
        if loop is None:
            if inspect.iscoroutine(result):
                result.close()
            msg = "async handler called without an event loop"
            raise RuntimeError(msg)
        return loop.run_until_complete(result)
    return result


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


def _collect_guard_security_keys(route_registry: DIRegistry) -> list[DependencyKey]:
    """Return the non-seed security provider key invoked by Guard evaluation, if registered."""
    providers = route_registry.providers
    sec_prov = providers.get(SecurityContext)
    if sec_prov is not None and not sec_prov.is_seed:
        return [SecurityContext]
    named_sec_prov = providers.get("security_context")
    if named_sec_prov is not None and not named_sec_prov.is_seed:
        return ["security_context"]
    prin_prov = providers.get(Principal)
    if prin_prov is not None and not prin_prov.is_seed:
        return [Principal]
    named_prin_prov = providers.get("principal")
    if named_prin_prov is not None and not named_prin_prov.is_seed:
        return ["principal"]
    return []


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


def _build_request_seeds(
    request: Any,
    *,
    seed_request: bool,
    seed_principal: bool,
    seed_security_context: bool,
) -> dict[DependencyKey, Any]:
    """Build per-request DI seeds for Request and non-None Principal/SecurityContext attributes."""
    seeds: dict[DependencyKey, Any] = {}
    if seed_request:
        seeds[Request] = request
    if seed_principal:
        principal = getattr(request, "principal", None)
        if principal is not None:
            seeds[Principal] = principal
    if seed_security_context:
        sec_ctx = getattr(request, "security_context", None)
        if sec_ctx is not None:
            seeds[SecurityContext] = sec_ctx
    return seeds


def _seed_post_guard_request_attrs(
    req_ctx: DIContext,
    request: Any,
    *,
    seed_principal: bool,
    seed_security_context: bool,
) -> None:
    """Seed Principal or SecurityContext attached to ``request`` during guard execution when unseeded."""
    late_seeds: dict[DependencyKey, Any] = {}
    if seed_principal and not req_ctx.has_seed(Principal):
        principal = getattr(request, "principal", None)
        if principal is not None:
            late_seeds[Principal] = principal
    if seed_security_context and not req_ctx.has_seed(SecurityContext):
        sec_ctx = getattr(request, "security_context", None)
        if sec_ctx is not None:
            late_seeds[SecurityContext] = sec_ctx
    if late_seeds:
        req_ctx.seed(late_seeds)


def _iter_request_upload_resources(request: Any) -> list[Any]:
    """Collect any multipart or uploaded file resources attached to ``request``."""
    resources: list[Any] = []
    for attr in ("_uploads", "uploads", "_form_files", "_multipart_files"):
        value = getattr(request, attr, None)
        if value is None:
            continue
        if isinstance(value, Mapping):
            resources.extend(value.values())
        elif isinstance(value, Iterable) and not isinstance(value, (str, bytes, bytearray)):
            resources.extend(value)
        else:
            resources.append(value)
    return resources


def _close_request_uploads_sync(request: Any) -> None:
    """Close any multipart or upload file resources attached to ``request`` synchronously."""
    close_hook = getattr(request, "close_uploads", None)
    if callable(close_hook):
        with contextlib.suppress(Exception):
            close_hook()
    for resource in _iter_request_upload_resources(request):
        close_fn = getattr(resource, "close", None)
        if callable(close_fn):
            with contextlib.suppress(Exception):
                close_fn()


async def _close_request_uploads_async(request: Any) -> None:
    """Close any multipart or upload file resources attached to ``request`` asynchronously."""
    aclose_hook = getattr(request, "aclose_uploads", None)
    if callable(aclose_hook):
        with contextlib.suppress(Exception):
            res = aclose_hook()
            if inspect.isawaitable(res):
                await res
    else:
        close_hook = getattr(request, "close_uploads", None)
        if callable(close_hook):
            with contextlib.suppress(Exception):
                close_hook()
    for resource in _iter_request_upload_resources(request):
        aclose_fn = getattr(resource, "aclose", None)
        if callable(aclose_fn):
            with contextlib.suppress(Exception):
                res = aclose_fn()
                if inspect.isawaitable(res):
                    await res
            continue
        close_fn = getattr(resource, "close", None)
        if callable(close_fn):
            with contextlib.suppress(Exception):
                res = close_fn()
                if inspect.isawaitable(res):
                    await res


def _resolve_standalone_seed(
    plan: _ParamPlan,
    request: Any,
    app_ctx: DIContext | None,
) -> Any:
    """Resolve a framework seed parameter when no route DIRegistry is attached."""
    seed_key = plan.di_key
    if seed_key is Principal:
        val = getattr(request, "principal", None)
        if val is not None:
            return val
    elif seed_key is SecurityContext:
        val = getattr(request, "security_context", None)
        if val is not None:
            return val
    elif seed_key is not None and app_ctx is not None and app_ctx.has_seed(seed_key):
        return app_ctx.solve_sync(seed_key)

    if plan.has_default:
        return plan.default
    if plan.allows_none:
        return None
    if seed_key is not None:
        raise MissingSeedError(seed_key)
    msg = f"Seed {seed_key!r} was not provided for handler parameter {plan.name!r}"
    raise DIScopeError(msg)


def _assemble_non_di_args(
    plans: tuple[_ParamPlan, ...],
    request: Any,
    validated: Mapping[ParamKey, Any],
    app_ctx: DIContext | None,
) -> list[Any]:
    """Assemble positional handler arguments when no DI providers are involved."""
    args: list[Any] = []
    for plan in plans:
        if plan.kind == "request":
            args.append(request)
        elif plan.kind == "di_context":
            args.append(app_ctx if app_ctx is not None else (plan.default if plan.has_default else None))
        elif plan.kind == "param":
            if plan.param_key is not None and plan.param_key in validated:
                args.append(validated[plan.param_key])
            elif plan.has_default:
                args.append(plan.default)
            else:
                args.append(None)
        elif plan.kind == "default":
            args.append(plan.default)
        elif plan.kind == "seed":
            args.append(_resolve_standalone_seed(plan, request, app_ctx))
        else:
            args.append(plan.default if plan.has_default else None)
    return args


def _assemble_sync_fast_args(
    plans: tuple[_ParamPlan, ...],
    request: Any,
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
    for plan in plans:
        if plan.kind == "request":
            args.append(request)
        elif plan.kind == "param":
            if plan.param_key is not None and plan.param_key in validated:
                args.append(validated[plan.param_key])
            elif plan.has_default:
                args.append(plan.default)
            else:
                args.append(None)
        elif plan.kind == "default":
            args.append(plan.default)
        elif plan.kind == "seed":
            args.append(_resolve_standalone_seed(plan, request, app_ctx))
        elif plan.kind == "di" and plan.di_key is not None:
            if plan.is_seed:
                if req_scope_index is not None and plan.scope_index == req_scope_index:
                    if plan.di_key in req_seeds:
                        args.append(req_seeds[plan.di_key])
                    elif plan.has_default:
                        args.append(plan.default)
                    elif plan.allows_none:
                        args.append(None)
                    else:
                        raise MissingSeedError(plan.di_key, scope="request")
                elif app_ctx is not None and plan.scope_index == app_scope_index:
                    if app_ctx.has_seed(plan.di_key):
                        args.append(app_ctx.solve_sync(plan.di_key))
                    elif plan.has_default:
                        args.append(plan.default)
                    elif plan.allows_none:
                        args.append(None)
                    else:
                        raise MissingSeedError(plan.di_key, scope=app_ctx.scope)
                elif plan.has_default:
                    args.append(plan.default)
                elif plan.allows_none:
                    args.append(None)
                else:
                    raise MissingSeedError(plan.di_key)
                continue

            if app_ctx is not None and plan.scope_index == app_scope_index:
                args.append(app_ctx.solve_sync(plan.di_key))
            elif req_scope_index is not None and plan.scope_index == req_scope_index:
                args.append(
                    DIContext.solve_sync_fast(
                        registry,
                        req_scope_index,
                        plan.di_key,
                        parent=app_ctx,
                        seeds=req_seeds,
                        request_params=validated,
                        local_cache=req_cache,
                    )
                )
            elif handler_scope_index is not None and plan.scope_index == handler_scope_index:
                args.append(
                    DIContext.solve_sync_fast(
                        registry,
                        handler_scope_index,
                        plan.di_key,
                        parent=app_ctx,
                        seeds=req_seeds,
                        request_params=validated,
                        local_cache=handler_cache,
                    )
                )
            else:
                args.append(
                    DIContext.solve_sync_fast(
                        registry,
                        plan.scope_index,
                        plan.di_key,
                        parent=app_ctx,
                        seeds=req_seeds,
                        request_params=validated,
                    )
                )
        else:
            args.append(plan.default if plan.has_default else None)
    return args


def _assemble_scoped_sync_args(
    plans: tuple[_ParamPlan, ...],
    request: Any,
    validated: Mapping[ParamKey, Any],
    ctx: DIContext,
) -> list[Any]:
    """Assemble handler arguments synchronously from an active scoped DIContext."""
    args: list[Any] = []
    for plan in plans:
        if plan.kind == "request":
            args.append(request)
        elif plan.kind == "di_context":
            args.append(ctx)
        elif plan.kind == "param":
            if plan.param_key is not None and plan.param_key in validated:
                args.append(validated[plan.param_key])
            elif plan.has_default:
                args.append(plan.default)
            else:
                args.append(None)
        elif plan.kind == "default":
            args.append(plan.default)
        elif plan.kind == "seed":
            args.append(_resolve_standalone_seed(plan, request, ctx))
        elif plan.kind == "di" and plan.di_key is not None:
            if plan.is_seed and not ctx.has_seed(plan.di_key):
                if plan.has_default:
                    args.append(plan.default)
                    continue
                if plan.allows_none:
                    args.append(None)
                    continue
            args.append(ctx.solve_sync(plan.di_key))
        else:
            args.append(plan.default if plan.has_default else None)
    return args


async def _assemble_scoped_async_args(
    plans: tuple[_ParamPlan, ...],
    request: Any,
    validated: Mapping[ParamKey, Any],
    ctx: DIContext,
) -> list[Any]:
    """Assemble handler arguments asynchronously from an active scoped DIContext."""
    args: list[Any] = []
    for plan in plans:
        if plan.kind == "request":
            args.append(request)
        elif plan.kind == "di_context":
            args.append(ctx)
        elif plan.kind == "param":
            if plan.param_key is not None and plan.param_key in validated:
                args.append(validated[plan.param_key])
            elif plan.has_default:
                args.append(plan.default)
            else:
                args.append(None)
        elif plan.kind == "default":
            args.append(plan.default)
        elif plan.kind == "seed":
            args.append(_resolve_standalone_seed(plan, request, ctx))
        elif plan.kind == "di" and plan.di_key is not None:
            if plan.is_seed and not ctx.has_seed(plan.di_key):
                if plan.has_default:
                    args.append(plan.default)
                    continue
                if plan.allows_none:
                    args.append(None)
                    continue
            args.append(await ctx.solve(plan.di_key))
        else:
            args.append(plan.default if plan.has_default else None)
    return args


def _resolve_security_context_sync(
    req_ctx: DIContext | None,
    request: Any,
) -> SecurityContext:
    """Resolve a SecurityContext from the active request DIContext or request attributes synchronously."""
    if req_ctx is not None:
        providers = req_ctx.registry.providers
        sec_provider = providers.get(SecurityContext)
        if sec_provider is not None and (not sec_provider.is_seed or req_ctx.has_seed(SecurityContext)):
            ctx = req_ctx.solve_sync(SecurityContext)
            if isinstance(ctx, SecurityContext):
                return ctx
        elif "security_context" in providers:
            ctx = req_ctx.solve_sync("security_context")
            if isinstance(ctx, SecurityContext):
                return ctx
        else:
            prin_provider = providers.get(Principal)
            if prin_provider is not None and (not prin_provider.is_seed or req_ctx.has_seed(Principal)):
                principal = req_ctx.solve_sync(Principal)
                return SecurityContext(principal=principal if isinstance(principal, Principal) else None)
            if "principal" in providers:
                principal = req_ctx.solve_sync("principal")
                return SecurityContext(principal=principal if isinstance(principal, Principal) else None)
        fallback_principal = getattr(request, "principal", None)
        return SecurityContext(principal=fallback_principal if isinstance(fallback_principal, Principal) else None)

    existing_ctx = getattr(request, "security_context", None)
    if isinstance(existing_ctx, SecurityContext):
        return existing_ctx
    existing_principal = getattr(request, "principal", None)
    return SecurityContext(principal=existing_principal if isinstance(existing_principal, Principal) else None)


async def _resolve_security_context_async(
    req_ctx: DIContext | None,
    request: Any,
) -> SecurityContext:
    """Resolve a SecurityContext from the active request DIContext or request attributes asynchronously."""
    if req_ctx is not None:
        providers = req_ctx.registry.providers
        sec_provider = providers.get(SecurityContext)
        if sec_provider is not None and (not sec_provider.is_seed or req_ctx.has_seed(SecurityContext)):
            ctx = await req_ctx.solve(SecurityContext)
            if isinstance(ctx, SecurityContext):
                return ctx
        elif "security_context" in providers:
            ctx = await req_ctx.solve("security_context")
            if isinstance(ctx, SecurityContext):
                return ctx
        else:
            prin_provider = providers.get(Principal)
            if prin_provider is not None and (not prin_provider.is_seed or req_ctx.has_seed(Principal)):
                principal = await req_ctx.solve(Principal)
                return SecurityContext(principal=principal if isinstance(principal, Principal) else None)
            if "principal" in providers:
                principal = await req_ctx.solve("principal")
                return SecurityContext(principal=principal if isinstance(principal, Principal) else None)
        fallback_principal = getattr(request, "principal", None)
        return SecurityContext(principal=fallback_principal if isinstance(fallback_principal, Principal) else None)

    existing_ctx = getattr(request, "security_context", None)
    if isinstance(existing_ctx, SecurityContext):
        return existing_ctx
    existing_principal = getattr(request, "principal", None)
    return SecurityContext(principal=existing_principal if isinstance(existing_principal, Principal) else None)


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
    security_keys = _collect_guard_security_keys(route_registry) if route_registry is not None else []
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
                for security_key in _collect_guard_security_keys(route_registry):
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
    request: Any,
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


def _resolve_guard_principal(arg: _GuardArg, guard: Callable[..., Any], sec_ctx: SecurityContext) -> Any:
    """Return the authenticated principal for a guard argument, rejecting requests without one."""
    principal = sec_ctx.principal
    if principal is not None or arg.allows_none:
        return principal
    if arg.has_default:
        return arg.default
    guard_name = getattr(guard, "__name__", repr(guard))
    msg = f"Guard {guard_name} rejected request"
    raise PermissionDeniedError(msg)


def _reject_sync_guard_result(guard: Callable[..., Any], res: Any) -> None:
    """Reject a False result and fail closed on an awaitable returned by a guard compiled as synchronous.

    A plain ``def`` wrapper around an ``async def`` guard is compiled as
    synchronous, so its coroutine can never be awaited here. The awaitable is
    closed and the request fails instead of passing unchecked.
    """
    guard_name = getattr(guard, "__name__", repr(guard))
    if res is False:
        msg = f"Guard {guard_name} rejected request"
        raise PermissionDeniedError(msg)
    if inspect.isawaitable(res):
        if inspect.iscoroutine(res):
            res.close()
        msg = (
            f"Guard {guard_name} returned an awaitable from a synchronous callable; "
            "declare the guard, or the wrapper around it, with 'async def'"
        )
        raise TypeError(msg)


def _enforce_guards_sync(
    plans: tuple[_GuardPlan, ...],
    request: Any,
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
                sec_ctx = _resolve_security_context_sync(req_ctx, request)
            sec_ctx.enforce(cast("Guard", guard))
            continue
        if not plan.args:
            res = guard()
        else:
            call_args: list[Any] = []
            for arg in plan.args:
                kind = arg.kind
                if kind == "di":
                    if arg.key is None:
                        call_args.append(arg.default)
                    elif req_ctx is None or (arg.is_seed and not req_ctx.has_seed(arg.key)):
                        call_args.append(_guard_arg_fallback(arg, guard))
                    else:
                        call_args.append(req_ctx.solve_sync(arg.key))
                elif kind == "security_context" or kind == "principal":
                    if sec_ctx is None:
                        sec_ctx = _resolve_security_context_sync(req_ctx, request)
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
    request: Any,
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
                sec_ctx = await _resolve_security_context_async(req_ctx, request)
            sec_ctx.enforce(cast("Guard", guard))
            continue
        if not plan.args:
            res = guard()
        else:
            call_args: list[Any] = []
            for arg in plan.args:
                kind = arg.kind
                if kind == "di":
                    if arg.key is None:
                        call_args.append(arg.default)
                    elif req_ctx is None or (arg.is_seed and not req_ctx.has_seed(arg.key)):
                        call_args.append(_guard_arg_fallback(arg, guard))
                    else:
                        call_args.append(await req_ctx.solve(arg.key))
                elif kind == "security_context" or kind == "principal":
                    if sec_ctx is None:
                        sec_ctx = await _resolve_security_context_async(req_ctx, request)
                    call_args.append(
                        sec_ctx if kind == "security_context" else _resolve_guard_principal(arg, guard, sec_ctx)
                    )
                else:
                    call_args.append(_resolve_guard_static_arg(arg, guard, request, validated, seed_ctx))
            res = guard(*call_args)
        if inspect.isawaitable(res):
            res = await res
        if res is False:
            guard_name = getattr(guard, "__name__", repr(guard))
            msg = f"Guard {guard_name} rejected request"
            raise PermissionDeniedError(msg)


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


def _runs_before_send(raw: Any, vr_cls: Any) -> bool:
    """Return True when before_send hooks apply to a successful handler result.

    Hooks run on every fully buffered result: a native response, a JSON or byte payload, and a buffered
    response struct such as an HTMX fragment or Inertia page. Streaming, Arrow, storage, and tuple results
    keep their direct submission path.
    """
    if isinstance(raw, vr_cls) or not _is_potential_special_return(raw):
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
    vr_cls: Any,
    submit: Callable[[Any], None],
) -> None:
    """Submit a pre-serialized (status, byte_headers, body_or_view) tuple."""
    sp_str_headers = _to_str_header_pairs(list(sp_headers)) if sp_headers else None
    if isinstance(sp_body, memoryview) and vr_cls is Response:
        submit(Response.from_buffer(sp_status, sp_body, sp_str_headers, request_id))
        return
    submit(
        vr_cls(
            status=sp_status,
            body=bytes(sp_body) if isinstance(sp_body, memoryview) else sp_body,
            headers=sp_str_headers,
            request_id=request_id,
        )
    )


async def _submit_async_storage_response(
    resp: StreamingStorageResponse,
    request_id: int,
    vr_cls: Any = Response,
    submit: Callable[[Any], None] = submit_response,
) -> None:
    """Resolve an AsyncObjectStore-backed StreamingStorageResponse and submit its payload."""
    sp_status, sp_headers, sp_body = await resp.to_async_fastpath_tuple()
    _submit_fastpath_tuple(sp_status, sp_headers, sp_body, request_id, vr_cls, submit)


def _dispatch_special_return(
    raw: Any,
    request_id: int,
    vr_cls: Any,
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
        return _submit_async_storage_response(raw, request_id, vr_cls, submit)

    special = serialize_fastpath_special_result(raw, default_status=status_code)
    if special is not None:
        sp_status, sp_headers, sp_body = special
        _submit_fastpath_tuple(sp_status, sp_headers, sp_body, request_id, vr_cls, submit)
        return True

    unary_tuple = _extract_unary_tuple_response(raw)
    if unary_tuple is not None:
        tup_status, tup_headers, tup_body = unary_tuple
        submit(vr_cls(status=tup_status, body=tup_body, headers=tup_headers or None, request_id=request_id))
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
        return _dispatch_special_return(raw, request_id, Response, submit_response, status_code=default_status)
    if isinstance(raw, msgspec.Struct):
        if getattr(type(raw), "to_fastpath_tuple", None) is None:
            return False
    elif dataclasses.is_dataclass(raw):
        return False
    return _dispatch_special_return(raw, request_id, Response, submit_response, status_code=default_status)
