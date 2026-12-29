"""Guard plan compilation and argument binding metadata."""

import inspect
from collections.abc import Callable, Sequence
from typing import Any, ClassVar, Final, Literal, get_origin

import msgspec

from vertebra._vertebra import Request
from vertebra.di import (
    DependencyKey,
    DIContext,
    DIRegistrationError,
    DIRegistry,
    DIScopeError,
    MissingProviderError,
    inspect_callable_bindings,
)
from vertebra.di.core import unwrap_optional_type
from vertebra.framework.app import State, Vertebra
from vertebra.framework.params import ParamDeclaration, extract_param_declaration
from vertebra.framework.routing.router import Controller, Route
from vertebra.framework.security import (
    Guard,
    Principal,
    SecurityContext,
    collect_guard_security_keys,
)
from vertebra.framework.security.policy import AuthenticationPolicy, public, required
from vertebra.framework.security.principal import (
    AuthorizationPredicate,
    AuthorizationSnapshot,
)

__all__ = (
    "PublicController",
    "SecureController",
    "_GuardArg",
    "_GuardPlan",
    "_compile_callable_guard_plan",
    "_compile_guard_plans",
    "_compile_security_guard_plan",
)


class SecureController(Controller):
    """Controller subclass defaulting all owned routes to ``required()`` authentication."""

    auth: ClassVar[AuthenticationPolicy | None] = required()


class PublicController(SecureController):
    """Controller subclass defaulting all owned routes to ``public()`` unauthenticated access."""

    auth: ClassVar[AuthenticationPolicy | None] = public()


_GUARD_DI_SCOPES: Final[frozenset[str]] = frozenset({"app", "request"})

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
    security_ctx_scope_index: int = -1
    principal_scope_index: int = -1

    def invoke_with_keywords(self, values: list[Any]) -> Any:
        """Bind the trailing keyword-only parameters by their declared names."""
        split = len(values) - len(self.keyword_names)
        kwargs = dict(zip(self.keyword_names, values[split:], strict=True))
        return self.guard(*values[:split], **kwargs)


def _unwrap_optional_type(annotation: Any) -> tuple[Any, bool]:
    """Unwrap a single-member Optional union into ``(inner_type, allows_none)``."""
    inner = unwrap_optional_type(annotation)
    return inner, inner is not annotation or annotation is type(None)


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
                security_ctx_scope_index = plan.scope_index
            else:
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
                registry_name=route_registry.name if route_registry is not None else None,
                known_keys=route_registry.providers if route_registry is not None else (),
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
