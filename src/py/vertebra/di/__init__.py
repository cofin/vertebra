"""Litestar 3.0 compatible dependency injection package for Vertebra."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.di._context import DIContext
    from vertebra.di.core import (
        DEFAULT_SCOPES,
        CaptiveDependencyError,
        CircularDependencyError,
        Dependency,
        DependencyKey,
        DependencyKind,
        DIContextClosedError,
        DIException,
        DIGraphError,
        DIRegistrationError,
        DIResolutionError,
        DIScopeError,
        DivergenceError,
        DivergenceWarning,
        InjectionParameter,
        InjectionTarget,
        MissingProviderError,
        MissingSeedError,
        NamedDependency,
        Provider,
        ProviderKind,
        RequestParameter,
        Scope,
        ScopeMismatchError,
        TypeDependency,
        provide,
    )
    from vertebra.di.registry import (
        DIRegistry,
        ValueGraphDivergence,
        check_divergence,
    )

__all__ = (
    "DEFAULT_SCOPES",
    "CaptiveDependencyError",
    "CircularDependencyError",
    "DIContext",
    "DIContextClosedError",
    "DIException",
    "DIGraphError",
    "DIRegistrationError",
    "DIRegistry",
    "DIResolutionError",
    "DIScopeError",
    "Dependency",
    "DependencyKey",
    "DependencyKind",
    "DivergenceError",
    "DivergenceWarning",
    "InjectionParameter",
    "InjectionTarget",
    "MissingProviderError",
    "MissingSeedError",
    "NamedDependency",
    "Provider",
    "ProviderKind",
    "RequestParameter",
    "Scope",
    "ScopeMismatchError",
    "TypeDependency",
    "ValueGraphDivergence",
    "check_divergence",
    "provide",
)

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "DIContext": ("vertebra.di._context", "DIContext"),
    "DIRegistry": ("vertebra.di.registry", "DIRegistry"),
    "ValueGraphDivergence": ("vertebra.di.registry", "ValueGraphDivergence"),
    "check_divergence": ("vertebra.di.registry", "check_divergence"),
}
for _symbol in __all__:
    if _symbol not in _LAZY_EXPORTS:
        _LAZY_EXPORTS[_symbol] = ("vertebra.di.core", _symbol)

__getattr__, __dir__ = lazy_exports(__name__, __all__, _LAZY_EXPORTS)
