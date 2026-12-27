"""Litestar 3.0 compatible dependency injection package for Vertebra."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.di._context import DIContext, PreparedDIContext
    from vertebra.di.core import (
        DEFAULT_SCOPES,
        CaptiveDependencyError,
        CircularDependencyError,
        Dependency,
        DependencyBinding,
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
        extract_dependency_marker,
        format_dependency_key,
        inspect_callable_bindings,
        provide,
        register_param_extractor,
        register_skip_validation_marker,
        unwrap_optional_type,
    )
    from vertebra.di.registry import (
        DIRegistry,
        ProviderPlan,
        ValueGraphDivergence,
        check_divergence,
        coerce_dependencies,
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
    "DependencyBinding",
    "DependencyKey",
    "DependencyKind",
    "DivergenceError",
    "DivergenceWarning",
    "InjectionParameter",
    "InjectionTarget",
    "MissingProviderError",
    "MissingSeedError",
    "NamedDependency",
    "PreparedDIContext",
    "Provider",
    "ProviderKind",
    "ProviderPlan",
    "RequestParameter",
    "Scope",
    "ScopeMismatchError",
    "TypeDependency",
    "ValueGraphDivergence",
    "check_divergence",
    "coerce_dependencies",
    "extract_dependency_marker",
    "format_dependency_key",
    "inspect_callable_bindings",
    "provide",
    "register_param_extractor",
    "register_skip_validation_marker",
    "unwrap_optional_type",
)

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "DIContext": ("vertebra.di._context", "DIContext"),
    "PreparedDIContext": ("vertebra.di._context", "PreparedDIContext"),
    "DIRegistry": ("vertebra.di.registry", "DIRegistry"),
    "ProviderPlan": ("vertebra.di.registry", "ProviderPlan"),
    "ValueGraphDivergence": ("vertebra.di.registry", "ValueGraphDivergence"),
    "check_divergence": ("vertebra.di.registry", "check_divergence"),
    "coerce_dependencies": ("vertebra.di.registry", "coerce_dependencies"),
}
for _symbol in __all__:
    if _symbol not in _LAZY_EXPORTS:
        _LAZY_EXPORTS[_symbol] = ("vertebra.di.core", _symbol)

__getattr__, __dir__ = lazy_exports(__name__, __all__, _LAZY_EXPORTS)
