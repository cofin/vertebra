"""Litestar 3.0 compatible dependency injection package for Vertebra."""

from __future__ import annotations

from vertebra.framework.di._context import DIContext
from vertebra.framework.di._core import (
    DEFAULT_SCOPES,
    CaptiveDependencyError,
    CircularDependencyError,
    Dependency,
    DependencyBinding,
    DependencyKey,
    DependencyKind,
    DIDivergenceError,
    DIError,
    DIRegistrationError,
    DIScopeError,
    MissingProviderError,
    NamedDependency,
    Provider,
    Scope,
    TypeDependency,
    extract_dependency_marker,
    inspect_callable_bindings,
    provide,
)
from vertebra.framework.di._registry import DIRegistry, ProviderPlan, coerce_dependencies

__all__ = (
    "DEFAULT_SCOPES",
    "CaptiveDependencyError",
    "CircularDependencyError",
    "DIContext",
    "DIDivergenceError",
    "DIError",
    "DIRegistrationError",
    "DIRegistry",
    "DIScopeError",
    "Dependency",
    "DependencyBinding",
    "DependencyKey",
    "DependencyKind",
    "MissingProviderError",
    "NamedDependency",
    "Provider",
    "ProviderPlan",
    "Scope",
    "TypeDependency",
    "coerce_dependencies",
    "extract_dependency_marker",
    "inspect_callable_bindings",
    "provide",
)
