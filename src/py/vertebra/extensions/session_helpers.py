"""Shared DI session-teardown and type-alias helpers for native database extensions."""

import inspect
from collections.abc import Iterable
from typing import Annotated, Any, Literal

from vertebra.di import Dependency, DependencyKey, DIRegistry, Provider

__all__ = (
    "make_type_alias",
    "route_requires_session_teardown",
)


def route_requires_session_teardown(
    registry: DIRegistry | None,
    direct_keys: Iterable[DependencyKey],
    session_dependency_keys: frozenset[DependencyKey],
    *,
    has_di_context: bool = False,
) -> bool:
    """Check at startup whether a route can acquire a database session directly or through DI."""
    if has_di_context:
        return True
    if registry is None:
        return False
    plans = registry.plans
    pending = list(direct_keys)
    visited: set[DependencyKey] = set()
    while pending:
        key = pending.pop()
        if key in visited:
            continue
        visited.add(key)
        plan = plans.get(key)
        if plan is None:
            continue
        if key in session_dependency_keys or plan.is_subgraph_context_aware:
            return True
        pending.extend(dep_key for _, dep_key in plan.dep_params)
    return False


def make_type_alias(
    dependency_key: str,
    target_type: type[Any],
    *,
    scope: Literal["app", "request"],
) -> Provider:
    """Create a type-keyed DI provider delegating to ``dependency_key`` at ``scope``."""
    annotation: Any = Annotated[target_type, Dependency(key=dependency_key)]

    def _provide_by_type(value: Any) -> Any:
        return value

    sig = inspect.Signature(
        parameters=[
            inspect.Parameter(
                name="value",
                kind=inspect.Parameter.POSITIONAL_OR_KEYWORD,
                annotation=annotation,
            )
        ],
        return_annotation=target_type,
    )
    _provide_by_type.__name__ = f"provide_{target_type.__name__}"
    _provide_by_type.__annotations__ = {"value": annotation, "return": target_type}
    return Provider(
        fn=_provide_by_type,
        key=target_type,
        scope=scope,
        sync_to_thread=False,
        signature=sig,
        return_type=target_type,
    )
