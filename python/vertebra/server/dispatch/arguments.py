"""Compile-time parameter planning, seed resolution, and handler argument assemblers."""

import dataclasses
import enum
import types
from collections import Counter, OrderedDict, defaultdict, deque
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from pathlib import PurePath
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Union, get_args, get_origin, is_typeddict
from uuid import UUID

import msgspec

from vertebra._vertebra import Request, Response
from vertebra.di import (
    DependencyKey,
    DIContext,
    DIRegistrationError,
    DIRegistry,
    DIScopeError,
    MissingProviderError,
    MissingSeedError,
    Provider,
)
from vertebra.framework.app import State, Vertebra
from vertebra.framework.params import (
    ParamDeclaration,
    ParamKey,
    RequestParams,
    UploadFile,
    extract_param_declaration,
)
from vertebra.framework.routing.router import WEBSOCKET_METHOD, Route
from vertebra.framework.routing.websocket import WebSocket
from vertebra.framework.security import Principal, SecurityContext
from vertebra.framework.security.principal import AuthorizationSnapshot
from vertebra.framework.security.websocket import WebSocketConnectAuthorization
from vertebra.utils.type_guards import is_msgspec_struct_type

if TYPE_CHECKING:
    from vertebra.server.dispatch.handlers import CompiledHandlerPlan

__all__ = ()

_WEBSOCKET_SEED_TYPES: frozenset[type[Any]] = frozenset({WebSocket, WebSocketConnectAuthorization})
_FRAMEWORK_SEED_TYPES: frozenset[type[Any]] = frozenset(
    {Request, Route, Vertebra, State, SecurityContext, Principal, AuthorizationSnapshot, *_WEBSOCKET_SEED_TYPES}
)
_BARE_DI_EXCLUDED_TYPES: frozenset[type[Any]] = frozenset(
    {
        str,
        int,
        float,
        bool,
        bytes,
        bytearray,
        memoryview,
        dict,
        list,
        tuple,
        set,
        frozenset,
        complex,
        type(None),
        object,
        UUID,
        Decimal,
        date,
        datetime,
        time,
        timedelta,
        Counter,
        OrderedDict,
        defaultdict,
        deque,
        PurePath,
        Response,
        UploadFile,
        DIContext,
        *_FRAMEWORK_SEED_TYPES,
    }
)
_BARE_DI_EXCLUDED_MODULES: frozenset[str] = frozenset({"builtins", "collections", "collections.abc", "typing", "types"})
_EMPTY_PARAM_MAP: MappingProxyType[str, Any] = MappingProxyType({})
EMPTY_VALIDATED_PARAMS: MappingProxyType[ParamKey, Any] = MappingProxyType({})
_EMPTY_SEED_MAP: dict[DependencyKey, Any] = {}
type ParamExtractor = Callable[[Any], Mapping[ParamKey, Any]]
type SeedBuilder = Callable[[Request], dict[DependencyKey, Any]]
type PreGuardReader = Callable[[Any], tuple[Mapping[ParamKey, Any], Mapping[str, Any] | None]]
type PostGuardReader = Callable[
    [Any, Mapping[ParamKey, Any], Mapping[str, Any] | None, DIContext | None],
    Mapping[ParamKey, Any],
]


class ParamPlan(msgspec.Struct, frozen=True):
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


def name_invoker[F: Callable[..., Any]](fn: F, name: str) -> F:
    """Assign the canonical invoker name to a specialized compiled closure."""
    fn.__name__ = name
    fn.__qualname__ = name
    return fn


def _read_empty_path(_request: Any) -> Mapping[str, Any]:
    """Return the shared empty path-parameter mapping for routes without path parameters."""
    return _EMPTY_PARAM_MAP


def _extract_empty_validated(_request: Any) -> Mapping[ParamKey, Any]:
    """Return the shared empty validated-parameter mapping for routes without declared parameters."""
    return EMPTY_VALIDATED_PARAMS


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


def bind_param_extractor(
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


def bind_guard_param_readers(
    guard_params: RequestParams | None,
    deferred_params: RequestParams | None,
    guard_path_extractor: Callable[[Any], dict[str, Any]] | None,
    deferred_path_extractor: Callable[[Any], dict[str, Any]] | None,
) -> tuple[PreGuardReader, PostGuardReader]:
    """Bind pre-guard and post-guard parameter extractors once at route compile time."""
    if guard_params is None:
        pre_reader: PreGuardReader = _pre_guard_empty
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
        post_reader: PostGuardReader = _post_guard_noop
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


def build_default_route_registry(
    dependencies: Mapping[DependencyKey, Provider] | None = None,
) -> DIRegistry:
    """Build a frozen default DIRegistry seeded with standard framework scopes and types."""
    registry = DIRegistry(name="default", providers=())
    registry.register_seed(Vertebra, scope="app")
    registry.register_seed(State, scope="app")
    registry.register_seed(Request, scope="request")
    registry.register_seed(Route, scope="request")
    registry.register_seed(SecurityContext, scope="request")
    registry.register_seed(Principal, scope="request")
    registry.register_seed(AuthorizationSnapshot, scope="request")
    if dependencies:
        registry.register_many(dependencies)
    return registry.freeze()


def _empty_request_seeds(_request: Request) -> dict[DependencyKey, Any]:
    """Return the shared empty seed mapping when a route seeds neither Request nor Route."""
    return _EMPTY_SEED_MAP


def _seed_request_only(request: Request) -> dict[DependencyKey, Any]:
    """Return a single-entry seed mapping containing only the active Request."""
    return {Request: request}


def bind_request_seed_builder(
    seed_request: bool,
    bound_route: Route | None,
    seed_route: bool,
) -> SeedBuilder:
    """Bind a compile-time zero-branch request seed builder for ``Request`` and ``Route``."""
    if seed_request and seed_route and bound_route is not None:

        def _seed_both(request: Request, _route: Route = bound_route) -> dict[DependencyKey, Any]:
            return {Request: request, Route: _route}

        return _seed_both
    if seed_request:
        return _seed_request_only
    if seed_route and bound_route is not None:

        def _seed_route_only(_request: Request, _route: Route = bound_route) -> dict[DependencyKey, Any]:
            return {Route: _route}

        return _seed_route_only
    return _empty_request_seeds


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
    origin = get_origin(inner)
    candidate = origin if isinstance(origin, type) else inner
    if isinstance(candidate, type):
        if candidate in _FRAMEWORK_SEED_TYPES:
            return candidate, allows_none
        if route_registry is not None:
            provider = route_registry.providers.get(candidate)
            if provider is not None and provider.is_seed:
                return candidate, allows_none
    return None, False


def _is_bare_di_eligible_type(candidate: Any) -> bool:
    """Return True when ``candidate`` is a non-scalar, non-struct type eligible for bare DI."""
    if not isinstance(candidate, type):
        return False
    if candidate in _BARE_DI_EXCLUDED_TYPES or candidate.__module__ in _BARE_DI_EXCLUDED_MODULES:
        return False
    return not (
        is_msgspec_struct_type(candidate)
        or dataclasses.is_dataclass(candidate)
        or is_typeddict(candidate)
        or issubclass(candidate, (enum.Enum, PurePath))
        or (issubclass(candidate, tuple) and hasattr(candidate, "_fields"))
        or hasattr(candidate, "__pydantic_validator__")
        or hasattr(candidate, "__attrs_attrs__")
        or hasattr(candidate, "FromString")
    )


def resolve_bare_di_key(
    annotation: Any,
    route_registry: DIRegistry | None,
    *,
    handler_name: str,
    param_name: str,
) -> tuple[DependencyKey | None, bool]:
    """Resolve an unmarked type annotation to a uniquely registered DI provider key.

    Raises:
        DIRegistrationError: When two or more non-seed providers match ``annotation`` without a
            type-keyed binding.
    """
    if route_registry is None:
        return None, False
    inner, allows_none = _unwrap_optional_type(annotation)
    origin = get_origin(inner)
    candidate = origin if isinstance(origin, type) else inner
    if not _is_bare_di_eligible_type(candidate):
        return None, False
    if candidate in route_registry.providers:
        return candidate, allows_none
    matching_keys = [
        key
        for key, provider in route_registry.providers.items()
        if not provider.is_seed and provider.return_type is candidate
    ]
    if len(matching_keys) == 1:
        return matching_keys[0], allows_none
    if len(matching_keys) > 1:
        formatted = ", ".join(repr(key) for key in matching_keys)
        msg = (
            f"Handler {handler_name!r} parameter {param_name!r} has ambiguous bare DI type "
            f"{candidate.__name__!r} matching multiple providers ({formatted}); "
            "use NamedDependency[...] to select a specific binding"
        )
        raise DIRegistrationError(msg)
    return None, False


def can_solve_subgraph_sync_fast(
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
    if (
        root_plan.is_subgraph_async
        or root_plan.is_subgraph_generator
        or root_plan.is_subgraph_context_aware
        or root_plan.requires_thread
    ):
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
    plan: ParamPlan,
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
        if app_ctx is not None:
            provider = app_ctx.registry.get_provider(seed_key) or Provider.seed(seed_key, scope=app_ctx.scope)
            raise MissingSeedError(
                seed_key,
                provider=provider,
                seeded=app_ctx.seeds.keys(),
                owner=app_ctx,
                registry_name=app_ctx.registry.name,
            )
        raise MissingSeedError(
            seed_key,
            provider=Provider.seed(seed_key, scope="request"),
            seeded=(),
            owner=None,
            registry_name="default",
        )
    msg = f"Seed {seed_key!r} was not provided for handler parameter {plan.name!r}"
    raise DIScopeError(msg)


def resolve_sync_fast_di_arg(
    plan: ParamPlan,
    di_key: DependencyKey,
    validated: Mapping[ParamKey, Any],
    registry: DIRegistry,
    app_ctx: DIContext | None,
    app_scope_index: int | None,
    req_seeds: Mapping[DependencyKey, Any],
    req_scope_index: int | None,
    handler_scope_index: int | None,
    req_cache: dict[DependencyKey, Any] | None,
    handler_cache: dict[DependencyKey, Any] | None,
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
            raise MissingSeedError(
                di_key,
                provider=registry.get_provider(di_key) or Provider.seed(di_key, scope="request"),
                seeded=req_seeds.keys(),
                owner=None,
                registry_name=registry.name,
            )
        if app_ctx is not None and plan.scope_index == app_scope_index:
            if app_ctx.has_seed(di_key):
                return app_ctx.solve_sync(di_key)
            if plan.has_default:
                return plan.default
            if plan.allows_none:
                return None
            raise MissingSeedError(
                di_key,
                provider=registry.get_provider(di_key) or Provider.seed(di_key, scope=app_ctx.scope),
                seeded=app_ctx.seeds.keys(),
                owner=app_ctx,
                registry_name=registry.name,
            )
        if plan.has_default:
            return plan.default
        if plan.allows_none:
            return None
        fallback_scope = (
            registry.scopes[plan.scope_index] if 0 <= plan.scope_index < len(registry.scopes) else "request"
        )
        raise MissingSeedError(
            di_key,
            provider=registry.get_provider(di_key) or Provider.seed(di_key, scope=fallback_scope),
            seeded=(),
            owner=None,
            registry_name=registry.name,
        )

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


def _resolve_aux_plan_arg(plan: ParamPlan, ctx: DIContext | None) -> Any:
    """Resolve ``di_context``, ``default``, ``seed``, and fallback handler arguments."""
    kind = plan.kind
    if kind == "di_context":
        return ctx if ctx is not None else (plan.default if plan.has_default else None)
    if kind == "default":
        return plan.default
    if kind == "seed":
        return _resolve_standalone_seed(plan, ctx)
    return plan.default if plan.has_default else None


def assemble_sync_fast_args(
    plans: tuple[ParamPlan, ...],
    request: Request,
    validated: Mapping[ParamKey, Any],
    registry: DIRegistry,
    app_ctx: DIContext | None,
    req_seeds: Mapping[DependencyKey, Any],
    req_scope_index: int | None,
    handler_scope_index: int | None,
) -> list[Any]:
    """Assemble handler arguments on the zero-allocation pure-sync fast path."""
    count = len(plans)
    if count == 0:
        return []
    app_scope_index = app_ctx.scope_index if app_ctx is not None else None
    if count == 1:
        plan = plans[0]
        kind = plan.kind
        if kind == "param":
            if plan.param_key is not None and plan.param_key in validated:
                return [validated[plan.param_key]]
            return [plan.default if plan.has_default else None]
        if kind == "request":
            return [request]
        if kind == "di" and plan.di_key is not None:
            return [
                resolve_sync_fast_di_arg(
                    plan,
                    plan.di_key,
                    validated,
                    registry,
                    app_ctx,
                    app_scope_index,
                    req_seeds,
                    req_scope_index,
                    handler_scope_index,
                    None,
                    None,
                )
            ]
        return [_resolve_aux_plan_arg(plan, app_ctx)]

    req_cache: dict[DependencyKey, Any] | None = None
    handler_cache: dict[DependencyKey, Any] | None = None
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
            if not plan.is_seed:
                if req_scope_index is not None and plan.scope_index == req_scope_index and req_cache is None:
                    req_cache = {}
                elif (
                    handler_scope_index is not None
                    and plan.scope_index == handler_scope_index
                    and handler_cache is None
                ):
                    handler_cache = {}
            append(
                resolve_sync_fast_di_arg(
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
        else:
            append(_resolve_aux_plan_arg(plan, app_ctx))
    return args


def assemble_sync_args(
    plans: tuple[ParamPlan, ...],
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
        else:
            append(_resolve_aux_plan_arg(plan, ctx))
    return args


async def assemble_async_args(
    plans: tuple[ParamPlan, ...],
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
        else:
            append(_resolve_aux_plan_arg(plan, ctx))
    return args


def compile_handler_param_plans(
    bindings: Sequence[Any],
    *,
    handler_name: str,
    route_registry: DIRegistry | None,
    path_param_names: frozenset[str],
    bound_route: Route | None,
) -> tuple[list[ParamPlan], list[ParamDeclaration], list[DependencyKey], bool, bool, bool, bool]:
    """Classify handler bindings into _ParamPlan entries, parameter declarations, and DI metadata.

    Raises:
        DIRegistrationError: A parameter cannot be planned, or names ``WebSocket`` or
            ``WebSocketConnectAuthorization`` outside a ``WEBSOCKET`` route.
    """
    param_plans: list[ParamPlan] = []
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
                    ParamPlan(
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
                        ParamPlan(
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
                has_gen_di = has_gen_di or plan.is_subgraph_generator or plan.is_subgraph_context_aware
                param_plans.append(
                    ParamPlan(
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
                    ParamPlan(
                        name=binding.name,
                        kind="default",
                        has_default=True,
                        default=binding.default,
                    )
                )
                continue

            raise MissingProviderError(
                dep_key,
                registry_name=route_registry.name if route_registry is not None else None,
                known_keys=route_registry.providers if route_registry is not None else (),
            )

        seed_type, allows_none = _match_seed_annotation(binding.annotation, route_registry)
        if seed_type is not None:
            if seed_type in _WEBSOCKET_SEED_TYPES and (bound_route is None or bound_route.method != WEBSOCKET_METHOD):
                msg = (
                    f"Handler {handler_name!r} parameter {binding.name!r} uses {seed_type.__name__}, "
                    "which is available only on WebSocket routes"
                )
                raise DIRegistrationError(msg)
            if seed_type is Request and (
                route_registry is None
                or Request not in route_registry.providers
                or route_registry.providers[Request].is_seed
            ):
                param_plans.append(
                    ParamPlan(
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
                has_gen_di = has_gen_di or plan.is_subgraph_generator or plan.is_subgraph_context_aware
                param_plans.append(
                    ParamPlan(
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
                ParamPlan(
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
                ParamPlan(
                    name=binding.name,
                    kind="param",
                    param_key=param_decl.param_key,
                    has_default=param_decl.has_default,
                    default=param_decl.default,
                )
            )
            continue

        bare_di_key, bare_allows_none = resolve_bare_di_key(
            binding.annotation,
            route_registry,
            handler_name=handler_name,
            param_name=binding.name,
        )
        if bare_di_key is not None and route_registry is not None:
            plan = route_registry.get_plan(bare_di_key)
            handler_di_keys.append(bare_di_key)
            has_di_params = True
            has_async_di = has_async_di or plan.is_subgraph_async or plan.requires_thread
            has_gen_di = has_gen_di or plan.is_subgraph_generator or plan.is_subgraph_context_aware
            param_plans.append(
                ParamPlan(
                    name=binding.name,
                    kind="di",
                    di_key=bare_di_key,
                    scope_index=plan.scope_index,
                    has_default=binding.has_default,
                    default=binding.default,
                    allows_none=bare_allows_none,
                    is_seed=plan.provider.is_seed,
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


def build_no_di_flat_invoker(plan: "CompiledHandlerPlan", invoker_name: str) -> Callable[[Any], Any]:
    """Build a zero-branch invoker for unguarded handlers with no DI dependencies."""
    handler = plan.handler
    compiled_plans = plan.compiled_plans
    app_ctx = plan.bound_app_ctx
    compiled_params = plan.compiled_params
    path_extractor = plan.path_extractor

    if compiled_params is None:

        def _invoke_no_params(
            request: Request,
            _h: Any = handler,
            _plans: tuple[ParamPlan, ...] = compiled_plans,
            _app_ctx: DIContext | None = app_ctx,
        ) -> Any:
            return _h(*assemble_sync_args(_plans, request, EMPTY_VALIDATED_PARAMS, _app_ctx))

        return name_invoker(_invoke_no_params, invoker_name)

    param_keys = tuple(p.param_key for p in compiled_plans if p.kind == "param" and p.param_key is not None)
    if compiled_plans and len(param_keys) == len(compiled_plans):
        pos_extractor = compiled_params.compile_positional_extractor(param_keys)
        if pos_extractor is not None:
            if path_extractor is None:

                def _invoke_pos_no_path(
                    request: Request,
                    _h: Any = handler,
                    _extract_pos: Callable[[Request, Mapping[str, Any]], tuple[Any, ...]] = pos_extractor,
                ) -> Any:
                    return _h(*_extract_pos(request, _EMPTY_PARAM_MAP))

                return name_invoker(_invoke_pos_no_path, invoker_name)

            def _invoke_pos_with_path(
                request: Request,
                _h: Any = handler,
                _extract_pos: Callable[[Request, Mapping[str, Any]], tuple[Any, ...]] = pos_extractor,
                _read_path: Callable[[Any], dict[str, Any]] = path_extractor,
            ) -> Any:
                return _h(*_extract_pos(request, _read_path(request)))

            return name_invoker(_invoke_pos_with_path, invoker_name)

    extract = compiled_params.extract_and_validate
    if path_extractor is None:

        def _invoke_no_path(
            request: Request,
            _h: Any = handler,
            _plans: tuple[ParamPlan, ...] = compiled_plans,
            _extract: Callable[..., dict[ParamKey, Any]] = extract,
            _app_ctx: DIContext | None = app_ctx,
        ) -> Any:
            return _h(*assemble_sync_args(_plans, request, _extract(request), _app_ctx))

        return name_invoker(_invoke_no_path, invoker_name)

    def _invoke_with_path(
        request: Request,
        _h: Any = handler,
        _plans: tuple[ParamPlan, ...] = compiled_plans,
        _extract: Callable[..., dict[ParamKey, Any]] = extract,
        _read_path: Callable[[Any], dict[str, Any]] = path_extractor,
        _app_ctx: DIContext | None = app_ctx,
    ) -> Any:
        return _h(*assemble_sync_args(_plans, request, _extract(request, _read_path(request)), _app_ctx))

    return name_invoker(_invoke_with_path, invoker_name)
