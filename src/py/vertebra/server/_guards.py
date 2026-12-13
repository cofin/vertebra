"""Guard plan compilation, security context resolution, enforcement, and guarded invoker builders."""

import inspect
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal, cast, get_origin

import msgspec

from vertebra._vertebra import Request
from vertebra.framework._app import State, Vertebra
from vertebra.framework._exceptions import NotAuthorizedException
from vertebra.framework._router import Route
from vertebra.framework.di import (
    DependencyKey,
    DIContext,
    DIRegistrationError,
    DIRegistry,
    DIScopeError,
    MissingProviderError,
    inspect_callable_bindings,
)
from vertebra.framework.params import (
    ParamDeclaration,
    ParamKey,
    extract_param_declaration,
)
from vertebra.framework.security import (
    Guard,
    PermissionDeniedError,
    Principal,
    SecurityContext,
    collect_guard_security_keys,
)
from vertebra.framework.security._principal import (
    AuthorizationPredicate,
    AuthorizationSnapshot,
    resolve_authorization,
)
from vertebra.server._args import (
    _EMPTY_VALIDATED_PARAMS,
    _assemble_async_args,
    _assemble_sync_args,
    _assemble_sync_fast_args,
    _bind_guard_param_readers,
    _build_request_seeds,
    _name_invoker,
    _ParamPlan,
    _PostGuardReader,
    _PreGuardReader,
    _unwrap_optional_type,
)
from vertebra.server._responses import _direct_submit_status

if TYPE_CHECKING:
    from vertebra.server._handler_spec import _CompiledHandlerPlan

__all__ = (
    "_build_async_scoped_guarded",
    "_build_sync_fast_guarded",
    "_build_sync_scoped_guarded",
    "_compile_guard_plans",
)

_GUARD_DI_SCOPES: Final[frozenset[str]] = frozenset({"app", "request"})
_UNRESOLVED_GUARD_ARG: Final[object] = object()
type _GuardArgKind = Literal[
    "request",
    "route",
    "state",
    "app",
    "security_context",
    "principal",
    "authorization_snapshot",
    "di_context",
    "param",
    "di",
]


class _GuardArg(msgspec.Struct, frozen=True):
    """Pre-compiled argument binding descriptor for a single callable guard parameter."""

    kind: _GuardArgKind
    key: Any = None
    has_default: bool = False
    default: Any = None
    allows_none: bool = False
    is_seed: bool = False
    scope_index: int = -1


class _GuardPlan(msgspec.Struct, frozen=True):
    """Pre-compiled execution plan for a single route guard."""

    guard: Callable[..., Any]
    is_security_guard: bool = False
    is_authorization_predicate: bool = False
    bound_route: Route | None = None
    is_async: bool = False
    args: tuple[_GuardArg, ...] = ()
    keyword_names: tuple[str, ...] = ()
    security_ctx_di_key: Any = None
    principal_di_key: Any = None
    security_ctx_scope_index: int = -1
    principal_scope_index: int = -1

    def invoke_with_keywords(self, values: list[Any]) -> Any:
        """Bind the trailing keyword-only parameters by their declared names."""
        split = len(values) - len(self.keyword_names)
        kwargs = dict(zip(self.keyword_names, values[split:], strict=True))
        return self.guard(*values[:split], **kwargs)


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


def _has_snapshot_provider_or_seed(req_ctx: DIContext) -> bool:
    """Return True when ``AuthorizationSnapshot`` is backed by a non-seed provider or active seed."""
    snap_provider = req_ctx.registry.providers.get(AuthorizationSnapshot)
    return snap_provider is not None and (not snap_provider.is_seed or req_ctx.has_seed(AuthorizationSnapshot))


def _resolve_security_context_sync(
    req_ctx: DIContext | None,
) -> SecurityContext:
    """Resolve a SecurityContext from the active request DIContext synchronously, failing closed when absent."""
    if req_ctx is None:
        return SecurityContext(principal=None)
    key, wrap_principal = _select_security_provider_key(req_ctx)
    sec_ctx = (
        SecurityContext(principal=None)
        if key is None
        else _coerce_resolved_security_context(req_ctx.solve_sync(key), wrap_principal=wrap_principal)
    )
    if sec_ctx.authorization is None and _has_snapshot_provider_or_seed(req_ctx):
        resolved_snap = req_ctx.solve_sync(AuthorizationSnapshot)
        if isinstance(resolved_snap, AuthorizationSnapshot):
            sec_ctx = msgspec.structs.replace(sec_ctx, authorization=resolved_snap)
    return sec_ctx


async def _resolve_security_context_async(
    req_ctx: DIContext | None,
) -> SecurityContext:
    """Resolve a SecurityContext from the active request DIContext asynchronously, failing closed when absent."""
    if req_ctx is None:
        return SecurityContext(principal=None)
    key, wrap_principal = _select_security_provider_key(req_ctx)
    sec_ctx = (
        SecurityContext(principal=None)
        if key is None
        else _coerce_resolved_security_context(await req_ctx.solve(key), wrap_principal=wrap_principal)
    )
    if sec_ctx.authorization is None and _has_snapshot_provider_or_seed(req_ctx):
        resolved_snap = await req_ctx.solve(AuthorizationSnapshot)
        if isinstance(resolved_snap, AuthorizationSnapshot):
            sec_ctx = msgspec.structs.replace(sec_ctx, authorization=resolved_snap)
    return sec_ctx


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
                plans.append(
                    msgspec.structs.replace(
                        security_plan,
                        guard=guard,
                        is_security_guard=True,
                        is_authorization_predicate=False,
                        bound_route=None,
                    )
                )
            continue
        if isinstance(guard, AuthorizationPredicate):
            if security_plan is None:
                security_plan = _compile_security_guard_plan(guard, route_registry, di_keys)
            plans.append(
                msgspec.structs.replace(
                    security_plan,
                    guard=guard,
                    is_security_guard=False,
                    is_authorization_predicate=True,
                    bound_route=bound_route,
                )
            )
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
    guard: Callable[..., Any],
    route_registry: DIRegistry | None,
    di_keys: list[DependencyKey],
) -> _GuardPlan:
    """Pre-resolve which SecurityContext, Principal, or AuthorizationSnapshot provider a guard evaluates against."""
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
        snap_provider = route_registry.providers.get(AuthorizationSnapshot)
        if snap_provider is not None and not snap_provider.is_seed:
            snap_plan = route_registry.get_plan(AuthorizationSnapshot)
            is_async = is_async or snap_plan.is_subgraph_async or snap_plan.requires_thread
            if AuthorizationSnapshot not in di_keys:
                di_keys.append(AuthorizationSnapshot)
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
    """Compile argument bindings for a callable guard, validating DI scopes and parameter markers."""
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
            if route_registry is not None and seed_kind in (
                "security_context",
                "principal",
                "authorization_snapshot",
            ):
                for security_key in collect_guard_security_keys(route_registry.providers):
                    security_plan = route_registry.get_plan(security_key)
                    is_async = is_async or security_plan.is_subgraph_async or security_plan.requires_thread
                    if security_key not in di_keys:
                        di_keys.append(security_key)
                if seed_kind == "authorization_snapshot":
                    snap_provider = route_registry.providers.get(AuthorizationSnapshot)
                    if snap_provider is not None and not snap_provider.is_seed:
                        snap_plan = route_registry.get_plan(AuthorizationSnapshot)
                        is_async = is_async or snap_plan.is_subgraph_async or snap_plan.requires_thread
                        if AuthorizationSnapshot not in di_keys:
                            di_keys.append(AuthorizationSnapshot)
            origin_inner = get_origin(inner)
            resolved_key = (
                bound_route if seed_kind == "route" else (origin_inner if isinstance(origin_inner, type) else inner)
            )
            args.append(
                _GuardArg(
                    kind=seed_kind,
                    key=resolved_key,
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

        if not binding.is_keyword_only and (inner is Any or inner is object):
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

    return _GuardPlan(
        guard=guard,
        is_async=is_async,
        args=tuple(args),
        keyword_names=tuple(binding.name for binding in bindings if binding.is_keyword_only),
    )


def _guard_seed_kind(annotation: Any) -> _GuardArgKind | None:
    """Map a framework seed annotation (including generic Principal[UserT]) onto its guard argument kind."""
    origin = get_origin(annotation)
    candidate = origin if isinstance(origin, type) else annotation
    if candidate is Request:
        return "request"
    if candidate is Route:
        return "route"
    if candidate is DIContext:
        return "di_context"
    if candidate is Vertebra:
        return "app"
    if candidate is State:
        return "state"
    if candidate is SecurityContext:
        return "security_context"
    if candidate is Principal:
        return "principal"
    if candidate is AuthorizationSnapshot:
        return "authorization_snapshot"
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


def _enforce_authorization_predicate(
    predicate: AuthorizationPredicate,
    sec_ctx: SecurityContext,
    *,
    request: Request,
    route: Route | None,
) -> None:
    """Evaluate an AuthorizationPredicate and raise 401 when authentication is required or 403 otherwise."""
    decision = predicate.decide(sec_ctx, request=request, route=route)
    if not decision.granted:
        if decision.authentication_required:
            raise NotAuthorizedException(decision.code)
        raise PermissionDeniedError(decision.code)


def _enforce_guards_sync(
    plans: tuple[_GuardPlan, ...],
    request: Request,
    req_ctx: DIContext | None,
    validated: Mapping[ParamKey, Any] = _EMPTY_VALIDATED_PARAMS,
    app_ctx: DIContext | None = None,
) -> None:
    """Evaluate pre-compiled synchronous guard plans, raising 401 or 403 on rejection."""
    sec_ctx: SecurityContext | None = None
    seed_ctx = req_ctx if req_ctx is not None else app_ctx
    for plan in plans:
        guard = plan.guard
        if plan.is_security_guard:
            if sec_ctx is None:
                sec_ctx = _resolve_security_context_sync(req_ctx)
            sec_ctx.enforce(cast("Guard", guard))
            continue
        if plan.is_authorization_predicate:
            if sec_ctx is None:
                sec_ctx = _resolve_security_context_sync(req_ctx)
            _enforce_authorization_predicate(
                cast("AuthorizationPredicate", guard),
                sec_ctx,
                request=request,
                route=plan.bound_route,
            )
            continue
        if not plan.args:
            res = guard()
        else:
            call_args: list[Any] = []
            for arg in plan.args:
                kind = arg.kind
                if kind == "di":
                    resolved = _resolve_guard_di_default_or_sentinel(arg, guard, seed_ctx)
                    call_args.append(
                        seed_ctx.solve_sync(arg.key)
                        if resolved is _UNRESOLVED_GUARD_ARG and seed_ctx is not None
                        else resolved
                    )
                elif kind == "security_context" or kind == "principal":
                    if sec_ctx is None:
                        sec_ctx = _resolve_security_context_sync(req_ctx)
                    call_args.append(
                        sec_ctx if kind == "security_context" else _resolve_guard_principal(arg, guard, sec_ctx)
                    )
                elif kind == "authorization_snapshot":
                    if sec_ctx is None:
                        sec_ctx = _resolve_security_context_sync(req_ctx)
                    if req_ctx is not None and _has_snapshot_provider_or_seed(req_ctx):
                        snap = req_ctx.solve_sync(AuthorizationSnapshot)
                        if isinstance(snap, AuthorizationSnapshot):
                            call_args.append(
                                resolve_authorization(snap, sec_ctx.restrictions) if sec_ctx.restrictions else snap
                            )
                            continue
                    call_args.append(sec_ctx.effective_authorization)
                else:
                    call_args.append(_resolve_guard_static_arg(arg, guard, request, validated, seed_ctx))
            res = plan.invoke_with_keywords(call_args) if plan.keyword_names else guard(*call_args)
        if res is not True and res is not None:
            _reject_sync_guard_result(guard, res)


async def _enforce_guards_async(
    plans: tuple[_GuardPlan, ...],
    request: Request,
    req_ctx: DIContext | None,
    validated: Mapping[ParamKey, Any] = _EMPTY_VALIDATED_PARAMS,
    app_ctx: DIContext | None = None,
) -> None:
    """Evaluate pre-compiled sync and async guard plans, raising 401 or 403 on rejection."""
    sec_ctx: SecurityContext | None = None
    seed_ctx = req_ctx if req_ctx is not None else app_ctx
    for plan in plans:
        guard = plan.guard
        if plan.is_security_guard:
            if sec_ctx is None:
                sec_ctx = await _resolve_security_context_async(req_ctx)
            sec_ctx.enforce(cast("Guard", guard))
            continue
        if plan.is_authorization_predicate:
            if sec_ctx is None:
                sec_ctx = await _resolve_security_context_async(req_ctx)
            _enforce_authorization_predicate(
                cast("AuthorizationPredicate", guard),
                sec_ctx,
                request=request,
                route=plan.bound_route,
            )
            continue
        if not plan.args:
            res = guard()
        else:
            call_args: list[Any] = []
            for arg in plan.args:
                kind = arg.kind
                if kind == "di":
                    resolved = _resolve_guard_di_default_or_sentinel(arg, guard, seed_ctx)
                    call_args.append(
                        await seed_ctx.solve(arg.key)
                        if resolved is _UNRESOLVED_GUARD_ARG and seed_ctx is not None
                        else resolved
                    )
                elif kind == "security_context" or kind == "principal":
                    if sec_ctx is None:
                        sec_ctx = await _resolve_security_context_async(req_ctx)
                    call_args.append(
                        sec_ctx if kind == "security_context" else _resolve_guard_principal(arg, guard, sec_ctx)
                    )
                elif kind == "authorization_snapshot":
                    if sec_ctx is None:
                        sec_ctx = await _resolve_security_context_async(req_ctx)
                    if req_ctx is not None and _has_snapshot_provider_or_seed(req_ctx):
                        snap = await req_ctx.solve(AuthorizationSnapshot)
                        if isinstance(snap, AuthorizationSnapshot):
                            call_args.append(
                                resolve_authorization(snap, sec_ctx.restrictions) if sec_ctx.restrictions else snap
                            )
                            continue
                    call_args.append(sec_ctx.effective_authorization)
                else:
                    call_args.append(_resolve_guard_static_arg(arg, guard, request, validated, seed_ctx))
            res = plan.invoke_with_keywords(call_args) if plan.keyword_names else guard(*call_args)
        if inspect.isawaitable(res):
            res = await res
        if res is False:
            _raise_guard_rejected(guard)


def _build_sync_fast_guarded(plan: "_CompiledHandlerPlan") -> Callable[[Any], Any]:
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
    bound_route = plan.bound_route
    seed_route = plan.seed_route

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
        _bound_route: Route | None = bound_route,
        _seed_route: bool = seed_route,
        _pre: _PreGuardReader = pre_guard,
        _post: _PostGuardReader = post_guard,
    ) -> Any:
        validated, cached_path = _pre(request)
        _enforce_guards_sync(_guards, request, None, validated, _app_ctx)
        validated = _post(request, validated, cached_path, None)
        seeds = _build_request_seeds(
            request,
            seed_request=_seed_req,
            bound_route=_bound_route,
            seed_route=_seed_route,
        )
        call_args = _assemble_sync_fast_args(_plans, request, validated, _reg, _app_ctx, seeds, _req_idx, _h_idx)
        return _h(*call_args)

    return _name_invoker(_invoke_guarded_di, "_invoke_sync_fast")


def _build_sync_scoped_guarded_req(
    plan: "_CompiledHandlerPlan",
    registry: DIRegistry,
    req_idx: int,
    pre_guard: _PreGuardReader,
    post_guard: _PostGuardReader,
) -> Callable[[Any], Any]:
    """Build a guarded request-scoped sync invoker specialized by has_handler_scope."""
    handler = plan.handler
    capture = plan.capture_response_status
    default_status = plan.status_code
    compiled_plans = plan.compiled_plans
    guards = plan.guard_plans
    app_ctx = plan.bound_app_ctx
    handler_idx = plan.handler_scope_index
    seed_req = plan.seed_request
    bound_route = plan.bound_route
    seed_route = plan.seed_route

    if plan.has_handler_scope and handler_idx is not None:

        def _invoke_req_handler(
            request: Request,
            _h: Any = handler,
            _capture: bool = capture,
            _status: int = default_status,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _guards: tuple[_GuardPlan, ...] = guards,
            _reg: DIRegistry = registry,
            _app_ctx: DIContext | None = app_ctx,
            _req_idx: int = req_idx,
            _h_idx: int = handler_idx,
            _seed_req: bool = seed_req,
            _bound_route: Route | None = bound_route,
            _seed_route: bool = seed_route,
            _pre: _PreGuardReader = pre_guard,
            _post: _PostGuardReader = post_guard,
        ) -> Any:
            validated, cached_path = _pre(request)
            seeds = _build_request_seeds(
                request,
                seed_request=_seed_req,
                bound_route=_bound_route,
                seed_route=_seed_route,
            )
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
                    result = _h(*_assemble_sync_args(_plans, request, validated, handler_ctx))
                    if _capture:
                        req_ctx.response_status = _direct_submit_status(result, _status)
                    return result

        return _name_invoker(_invoke_req_handler, "_invoke_sync_scoped")

    if plan.guard_compiled_params is None and plan.deferred_compiled_params is None:

        def _invoke_req_no_params(
            request: Request,
            _h: Any = handler,
            _capture: bool = capture,
            _status: int = default_status,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _guards: tuple[_GuardPlan, ...] = guards,
            _reg: DIRegistry = registry,
            _app_ctx: DIContext | None = app_ctx,
            _req_idx: int = req_idx,
            _seed_req: bool = seed_req,
            _bound_route: Route | None = bound_route,
            _seed_route: bool = seed_route,
        ) -> Any:
            seeds = _build_request_seeds(
                request,
                seed_request=_seed_req,
                bound_route=_bound_route,
                seed_route=_seed_route,
            )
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
                result = _h(*_assemble_sync_args(_plans, request, _EMPTY_VALIDATED_PARAMS, req_ctx))
                if _capture:
                    req_ctx.response_status = _direct_submit_status(result, _status)
                return result

        return _name_invoker(_invoke_req_no_params, "_invoke_sync_scoped")

    def _invoke_req_only(
        request: Request,
        _h: Any = handler,
        _capture: bool = capture,
        _status: int = default_status,
        _plans: tuple[_ParamPlan, ...] = compiled_plans,
        _guards: tuple[_GuardPlan, ...] = guards,
        _reg: DIRegistry = registry,
        _app_ctx: DIContext | None = app_ctx,
        _req_idx: int = req_idx,
        _seed_req: bool = seed_req,
        _bound_route: Route | None = bound_route,
        _seed_route: bool = seed_route,
        _pre: _PreGuardReader = pre_guard,
        _post: _PostGuardReader = post_guard,
    ) -> Any:
        validated, cached_path = _pre(request)
        seeds = _build_request_seeds(
            request,
            seed_request=_seed_req,
            bound_route=_bound_route,
            seed_route=_seed_route,
        )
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
            result = _h(*_assemble_sync_args(_plans, request, validated, req_ctx))
            if _capture:
                req_ctx.response_status = _direct_submit_status(result, _status)
            return result

    return _name_invoker(_invoke_req_only, "_invoke_sync_scoped")


def _build_sync_scoped_guarded(plan: "_CompiledHandlerPlan") -> Callable[[Any], Any]:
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


def _build_async_scoped_guarded_req(
    plan: "_CompiledHandlerPlan",
    registry: DIRegistry,
    req_idx: int,
    pre_guard: _PreGuardReader,
    post_guard: _PostGuardReader,
) -> Callable[[Any], Any]:
    """Build a guarded request-scoped async invoker specialized by has_handler_scope."""
    handler = plan.handler
    capture = plan.capture_response_status
    default_status = plan.status_code
    handler_is_async = plan.handler_is_async
    compiled_plans = plan.compiled_plans
    guards = plan.guard_plans
    app_ctx = plan.bound_app_ctx
    handler_idx = plan.handler_scope_index
    seed_req = plan.seed_request
    bound_route = plan.bound_route
    seed_route = plan.seed_route

    if plan.has_handler_scope and handler_idx is not None:

        async def _invoke_req_handler(
            request: Request,
            _h: Any = handler,
            _capture: bool = capture,
            _status: int = default_status,
            _h_is_async: bool = handler_is_async,
            _plans: tuple[_ParamPlan, ...] = compiled_plans,
            _guards: tuple[_GuardPlan, ...] = guards,
            _reg: DIRegistry = registry,
            _app_ctx: DIContext | None = app_ctx,
            _req_idx: int = req_idx,
            _h_idx: int = handler_idx,
            _seed_req: bool = seed_req,
            _bound_route: Route | None = bound_route,
            _seed_route: bool = seed_route,
            _pre: _PreGuardReader = pre_guard,
            _post: _PostGuardReader = post_guard,
        ) -> Any:
            validated, cached_path = _pre(request)
            seeds = _build_request_seeds(
                request,
                seed_request=_seed_req,
                bound_route=_bound_route,
                seed_route=_seed_route,
            )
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
                    if _h_is_async or inspect.isawaitable(result):
                        result = await result
                    if _capture:
                        req_ctx.response_status = _direct_submit_status(result, _status)
                    return result

        return _name_invoker(_invoke_req_handler, "_invoke_compiled_async")

    async def _invoke_req_only(
        request: Request,
        _h: Any = handler,
        _capture: bool = capture,
        _status: int = default_status,
        _h_is_async: bool = handler_is_async,
        _plans: tuple[_ParamPlan, ...] = compiled_plans,
        _guards: tuple[_GuardPlan, ...] = guards,
        _reg: DIRegistry = registry,
        _app_ctx: DIContext | None = app_ctx,
        _req_idx: int = req_idx,
        _seed_req: bool = seed_req,
        _bound_route: Route | None = bound_route,
        _seed_route: bool = seed_route,
        _pre: _PreGuardReader = pre_guard,
        _post: _PostGuardReader = post_guard,
    ) -> Any:
        validated, cached_path = _pre(request)
        seeds = _build_request_seeds(
            request,
            seed_request=_seed_req,
            bound_route=_bound_route,
            seed_route=_seed_route,
        )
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
            if _h_is_async or inspect.isawaitable(result):
                result = await result
            if _capture:
                req_ctx.response_status = _direct_submit_status(result, _status)
            return result

    return _name_invoker(_invoke_req_only, "_invoke_compiled_async")


def _build_async_scoped_guarded(plan: "_CompiledHandlerPlan") -> Callable[[Any], Any]:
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
