"""Frozen DI v3 dependency registry, graph compilation, and startup validation."""

from __future__ import annotations

import graphlib
import inspect
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra.framework import params as params_module
from vertebra.framework.di._core import (
    DEFAULT_SCOPES,
    CaptiveDependencyError,
    CircularDependencyError,
    DependencyBinding,
    DependencyKey,
    DependencyKind,
    DIDivergenceError,
    DIRegistrationError,
    DIScopeError,
    MissingProviderError,
    Provider,
    format_dependency_key,
    inspect_callable_bindings,
    unwrap_optional_type,
)

if TYPE_CHECKING:
    from vertebra.framework.params import ParamDeclaration

__all__ = (
    "DIRegistry",
    "ProviderPlan",
    "coerce_dependencies",
)


class ProviderPlan(msgspec.Struct, frozen=True, gc=False):
    """Compiled dependency resolution plan for a single registered provider.

    ``default_params`` lists only static defaults. A parameter whose default comes from a ``msgspec.Struct``
    field factory is left out, so the provider callable builds that default itself on every call. The same
    holds for an absent request parameter whose ``ParamDeclaration`` carries a ``default_factory``.
    ``seed_specs`` pairs each entry in ``seed_params`` with its absence policy ``(name, key, mode, fallback)``
    where ``mode`` is ``0`` for required seeds, ``1`` for static default or ``Optional`` fallback, and ``2``
    when the argument should be omitted so a struct ``default_factory`` runs.
    """

    key: DependencyKey
    provider: Provider
    scope_index: int
    bindings: tuple[DependencyBinding, ...]
    dep_params: tuple[tuple[str, DependencyKey], ...]
    seed_params: tuple[tuple[str, DependencyKey], ...]
    request_params: tuple[ParamDeclaration, ...]
    default_params: tuple[tuple[str, Any], ...]
    is_subgraph_async: bool
    is_subgraph_generator: bool
    requires_thread: bool
    seed_specs: tuple[tuple[str, DependencyKey, int, Any], ...] = ()


class DIRegistry:
    """Dependency registry supporting layered merging, graph compilation, and startup validation."""

    __slots__ = (
        "_di_plugins",
        "_frozen",
        "_plans",
        "_plans_view",
        "_providers",
        "_providers_view",
        "_scope_indices",
        "_scopes",
        "_topological_order",
    )

    def __init__(
        self,
        dependencies: Mapping[DependencyKey, Provider | Callable[..., Any]] | Sequence[Provider] | None = None,
        *,
        scopes: Sequence[str] = DEFAULT_SCOPES,
        di_plugins: Sequence[Any] = (),
        parent: DIRegistry | None = None,
    ) -> None:
        """Initialize a mutable dependency registry, optionally inheriting from a parent registry."""
        resolved_scopes = (
            parent._scopes if (parent is not None and scopes is DEFAULT_SCOPES) else _validate_scopes(scopes)
        )
        self._scopes: tuple[str, ...] = resolved_scopes
        self._scope_indices: dict[str, int] = {name: idx for idx, name in enumerate(resolved_scopes)}
        self._di_plugins: tuple[Any, ...] = _dedupe_plugins(
            parent._di_plugins if parent is not None else (), di_plugins
        )
        self._providers: dict[DependencyKey, Provider] = {}
        self._plans: dict[DependencyKey, ProviderPlan] = {}
        self._topological_order: tuple[DependencyKey, ...] = ()
        self._frozen: bool = False
        self._providers_view: MappingProxyType[DependencyKey, Provider] = MappingProxyType(self._providers)
        self._plans_view: MappingProxyType[DependencyKey, ProviderPlan] = MappingProxyType(self._plans)

        if parent is not None:
            for key, provider in parent._providers.items():
                self._validate_provider_scope(key, provider)
                self._providers[key] = provider

        if dependencies is not None:
            self.register_many(dependencies)

    @property
    def scopes(self) -> tuple[str, ...]:
        """Return the ordered scope chain from outermost to innermost."""
        return self._scopes

    @property
    def is_frozen(self) -> bool:
        """Return True once the dependency graph has been validated and frozen."""
        return self._frozen

    @property
    def providers(self) -> MappingProxyType[DependencyKey, Provider]:
        """Return a read-only view of registered providers keyed by ``DependencyKey``."""
        return self._providers_view

    @property
    def plans(self) -> MappingProxyType[DependencyKey, ProviderPlan]:
        """Return a read-only view of compiled ``ProviderPlan`` descriptors."""
        return self._plans_view

    @property
    def topological_order(self) -> tuple[DependencyKey, ...]:
        """Return dependency keys ordered with dependencies before dependents."""
        return self._topological_order

    @property
    def di_plugins(self) -> tuple[Any, ...]:
        """Return the deduplicated sequence of DI plugins registered on this registry."""
        return self._di_plugins

    def register(
        self,
        key_or_provider: DependencyKey | Provider,
        provider: Provider | Callable[..., Any] | None = None,
        *,
        scope: str | None = None,
    ) -> Provider:
        """Register a single provider or callable under an explicit or inferred key."""
        self._require_mutable()
        resolved = _coerce_single_registration(key_or_provider, provider, scope=scope)
        self._validate_provider_scope(resolved.resolved_key, resolved)
        self._providers[resolved.resolved_key] = resolved
        return resolved

    def register_seed(self, key: DependencyKey, *, scope: str = "request") -> Provider:
        """Register an externally supplied framework seed for ``scope``."""
        self._require_mutable()
        seed_provider = Provider.seed(key, scope=scope)
        self._validate_provider_scope(seed_provider.resolved_key, seed_provider)
        self._providers[seed_provider.resolved_key] = seed_provider
        return seed_provider

    def register_many(
        self,
        dependencies: Mapping[DependencyKey, Provider | Callable[..., Any]] | Sequence[Provider],
    ) -> None:
        """Register all providers from a mapping or sequence atomically."""
        self._require_mutable()
        coerced = coerce_dependencies(dependencies)
        for key, prov in coerced.items():
            self._validate_provider_scope(key, prov)
        self._providers.update(coerced)

    def merge(
        self,
        overrides: Mapping[DependencyKey, Provider | Callable[..., Any]] | Sequence[Provider] | None = None,
        *,
        di_plugins: Sequence[Any] = (),
    ) -> DIRegistry:
        """Create a new mutable child registry inheriting this registry's providers and plugins."""
        return DIRegistry(
            overrides,
            scopes=self._scopes,
            di_plugins=di_plugins,
            parent=self,
        )

    def freeze(self) -> DIRegistry:
        """Inspect, validate, topologically sort, and freeze the dependency graph."""
        if self._frozen:
            return self

        bindings_by_key: dict[DependencyKey, tuple[DependencyBinding, ...]] = {}
        dep_params_by_key: dict[DependencyKey, tuple[tuple[str, DependencyKey], ...]] = {}
        seed_params_by_key: dict[DependencyKey, tuple[tuple[str, DependencyKey], ...]] = {}
        seed_specs_by_key: dict[DependencyKey, tuple[tuple[str, DependencyKey, int, Any], ...]] = {}
        request_params_by_key: dict[DependencyKey, tuple[ParamDeclaration, ...]] = {}
        default_params_by_key: dict[DependencyKey, tuple[tuple[str, Any], ...]] = {}
        graph_deps_by_key: dict[DependencyKey, list[DependencyKey]] = {}
        request_scope_index = self._scope_indices.get("request")

        for key, provider in self._providers.items():
            scope_index = self._scope_indices[provider.scope]
            if provider.is_seed or provider.dependency is None:
                bindings_by_key[key] = ()
                dep_params_by_key[key] = ()
                seed_params_by_key[key] = ()
                seed_specs_by_key[key] = ()
                request_params_by_key[key] = ()
                default_params_by_key[key] = ()
                graph_deps_by_key[key] = []
                continue

            bindings = self.resolve_callable_bindings(provider.dependency)
            dep_params: list[tuple[str, DependencyKey]] = []
            seed_params: list[tuple[str, DependencyKey]] = []
            seed_specs: list[tuple[str, DependencyKey, int, Any]] = []
            request_params: list[ParamDeclaration] = []
            default_params: list[tuple[str, Any]] = []
            graph_deps: list[DependencyKey] = []

            for binding in bindings:
                if binding.is_variadic:
                    msg = f"Provider {format_dependency_key(key)} cannot declare variadic parameter {binding.name!r}"
                    raise DIRegistrationError(msg)

                if binding.marker is not None:
                    dep_key = binding.dependency_key
                    if dep_key is None:
                        if binding.has_default:
                            if binding.default_factory is None:
                                default_params.append((binding.name, binding.default))
                            continue
                        msg = (
                            f"Provider {format_dependency_key(key)} parameter {binding.name!r} "
                            "declares a TypeDependency marker without a concrete type annotation"
                        )
                        raise DIRegistrationError(msg)

                    target_provider = self._providers.get(dep_key)
                    if target_provider is None:
                        if binding.has_default:
                            if binding.default_factory is None:
                                default_params.append((binding.name, binding.default))
                            continue
                        raise MissingProviderError(
                            dep_key,
                            consumer=f"provider {format_dependency_key(key)} parameter {binding.name!r}",
                        )

                    target_scope_index = self._scope_indices[target_provider.scope]
                    if scope_index < target_scope_index:
                        raise CaptiveDependencyError(key, provider.scope, dep_key, target_provider.scope)

                    if target_provider.is_seed:
                        seed_params.append((binding.name, dep_key))
                        seed_specs.append(_build_seed_spec(binding, dep_key))
                    else:
                        dep_params.append((binding.name, dep_key))
                    graph_deps.append(dep_key)
                    continue

                seed_key = _match_seed_key(binding.annotation, self._providers)
                if seed_key is not None:
                    seed_provider = self._providers[seed_key]
                    seed_scope_index = self._scope_indices[seed_provider.scope]
                    if scope_index < seed_scope_index:
                        raise CaptiveDependencyError(key, provider.scope, seed_key, seed_provider.scope)
                    seed_params.append((binding.name, seed_key))
                    seed_specs.append(_build_seed_spec(binding, seed_key))
                    graph_deps.append(seed_key)
                    continue

                param_decl = params_module.extract_param_declaration(
                    binding.name,
                    binding.raw_annotation,
                    has_default=binding.has_default,
                    default=binding.default,
                    default_factory=binding.default_factory,
                    require_explicit_marker=True,
                )
                if param_decl is not None:
                    if request_scope_index is not None and scope_index < request_scope_index:
                        raise CaptiveDependencyError(
                            key,
                            provider.scope,
                            f"{param_decl.location}:{param_decl.wire_name}",
                            "request",
                        )
                    request_params.append(param_decl)
                    continue

                if binding.has_default:
                    if binding.default_factory is None:
                        default_params.append((binding.name, binding.default))
                    continue

                has_unmarked_match = binding.name in self._providers or (
                    isinstance(binding.annotation, type) and binding.annotation in self._providers
                )
                if has_unmarked_match:
                    msg = (
                        f"Unmarked parameter {binding.name!r} on provider {format_dependency_key(key)} "
                        "cannot use implicit dependency injection; add an explicit Dependency marker"
                    )
                else:
                    msg = (
                        f"No provider or explicit marker for parameter {binding.name!r} "
                        f"required by provider {format_dependency_key(key)}"
                    )
                raise MissingProviderError(
                    binding.name,
                    consumer=f"provider {format_dependency_key(key)}",
                    message=msg,
                )

            bindings_by_key[key] = bindings
            dep_params_by_key[key] = tuple(dep_params)
            seed_params_by_key[key] = tuple(seed_params)
            seed_specs_by_key[key] = tuple(seed_specs)
            request_params_by_key[key] = tuple(request_params)
            default_params_by_key[key] = tuple(default_params)
            graph_deps_by_key[key] = graph_deps

        sorter: graphlib.TopologicalSorter[DependencyKey] = graphlib.TopologicalSorter()
        for key, deps in graph_deps_by_key.items():
            sorter.add(key, *deps)

        try:
            topo_order = tuple(sorter.static_order())
        except graphlib.CycleError as exc:
            cycle: tuple[DependencyKey, ...] = tuple(exc.args[1]) if len(exc.args) > 1 else ()
            raise CircularDependencyError(cycle) from exc

        compiled_plans: dict[DependencyKey, ProviderPlan] = {}
        for key in topo_order:
            provider = self._providers[key]
            dep_entries = dep_params_by_key[key]
            child_plans = [compiled_plans[dep_key] for _, dep_key in dep_entries]
            is_subgraph_async = provider.is_async or any(child.is_subgraph_async for child in child_plans)
            is_subgraph_generator = (
                provider.is_generator
                or provider.is_async_generator
                or any(child.is_subgraph_generator for child in child_plans)
            )
            self_requires_thread = bool(provider.sync_to_thread) and not provider.is_async and not provider.is_seed
            requires_thread = self_requires_thread or any(child.requires_thread for child in child_plans)
            compiled_plans[key] = ProviderPlan(
                key=key,
                provider=provider,
                scope_index=self._scope_indices[provider.scope],
                bindings=bindings_by_key[key],
                dep_params=dep_entries,
                seed_params=seed_params_by_key[key],
                request_params=request_params_by_key[key],
                default_params=default_params_by_key[key],
                is_subgraph_async=is_subgraph_async,
                is_subgraph_generator=is_subgraph_generator,
                requires_thread=requires_thread,
                seed_specs=seed_specs_by_key[key],
            )

        self._plans.clear()
        self._plans.update(compiled_plans)
        self._topological_order = topo_order
        self._frozen = True
        return self

    def get_plan(self, key: DependencyKey) -> ProviderPlan:
        """Return the compiled ``ProviderPlan`` for ``key`` from a frozen registry."""
        self._require_frozen()
        plan = self._plans.get(key)
        if plan is None:
            raise MissingProviderError(key)
        return plan

    def validate_scope(
        self,
        scope: str,
        *,
        parent_scope: str | None = None,
        seed_keys: Collection[DependencyKey] = (),
    ) -> int:
        """Validate scope ordering and seed-scope ownership, returning the numeric scope index."""
        scope_index = self._scope_indices.get(scope)
        if scope_index is None:
            msg = f"Unknown scope {scope!r}; valid scopes: {self._scopes!r}"
            raise DIScopeError(msg)

        if parent_scope is not None:
            parent_index = self._scope_indices.get(parent_scope)
            if parent_index is None:
                msg = f"Unknown parent scope {parent_scope!r}; valid scopes: {self._scopes!r}"
                raise DIScopeError(msg)
            if scope_index <= parent_index:
                msg = (
                    f"Scope {scope!r} (index {scope_index}) must be narrower than "
                    f"parent scope {parent_scope!r} (index {parent_index})"
                )
                raise DIScopeError(msg)

        for seed_key in seed_keys:
            provider = self._providers.get(seed_key)
            if provider is not None and provider.is_seed and provider.scope != scope:
                msg = (
                    f"Seed {format_dependency_key(seed_key)} belongs to scope {provider.scope!r} "
                    f"and cannot be seeded in scope {scope!r}"
                )
                raise DIScopeError(msg)

        return scope_index

    def is_pure_sync_no_gen(self, keys: Sequence[DependencyKey]) -> bool:
        """Return True when every key's transitive subgraph is sync, generator-free, and non-threaded."""
        self._require_frozen()
        for key in keys:
            plan = self.get_plan(key)
            if plan.is_subgraph_async or plan.is_subgraph_generator or plan.requires_thread:
                return False
        return True

    def resolve_callable_bindings(
        self,
        fn: Callable[..., Any],
    ) -> tuple[DependencyBinding, ...]:
        """Inspect a callable or class using this registry's DI plugins."""
        return inspect_callable_bindings(fn, di_plugins=self._di_plugins)

    def collect_request_param_declarations(
        self,
        keys: Iterable[DependencyKey],
    ) -> tuple[ParamDeclaration, ...]:
        """Collect request-parameter declarations across the transitive dependency subgraph of ``keys``."""
        self._require_frozen()
        visited: set[DependencyKey] = set()
        declarations: list[ParamDeclaration] = []

        def _visit(dep_key: DependencyKey) -> None:
            if dep_key in visited:
                return
            visited.add(dep_key)
            plan = self.get_plan(dep_key)
            for _, child_key in plan.dep_params:
                _visit(child_key)
            if plan.request_params:
                declarations.extend(plan.request_params)

        for key in keys:
            _visit(key)
        return tuple(declarations)

    def check_divergence(
        self,
        other: DIRegistry,
        *,
        shared_scopes: Sequence[str] | None = None,
    ) -> None:
        """Raise ``DIDivergenceError`` if two frozen registries disagree on providers in ``shared_scopes``."""
        self._require_frozen()
        other._require_frozen()

        if shared_scopes is None:
            target_scopes = self._scopes[:-1]
        else:
            if isinstance(shared_scopes, (str, bytes, bytearray)):
                msg = "shared_scopes must be a sequence of scope names, not a string"
                raise DIRegistrationError(msg)
            target_scopes = tuple(shared_scopes)
            for scope_name in target_scopes:
                if scope_name not in self._scope_indices or scope_name not in other._scope_indices:
                    msg = f"Shared scope {scope_name!r} is not defined in both registries"
                    raise DIScopeError(msg)

        shared_scope_set = frozenset(target_scopes)
        if not shared_scope_set:
            return

        for key in self._topological_order:
            other_plan = other._plans.get(key)
            if other_plan is None:
                continue
            self_plan = self._plans[key]
            self_in_shared = self_plan.provider.scope in shared_scope_set
            other_in_shared = other_plan.provider.scope in shared_scope_set
            if not (self_in_shared or other_in_shared):
                continue

            report_scope = self_plan.provider.scope if self_in_shared else other_plan.provider.scope
            _assert_subgraph_equivalent(
                root_key=key,
                report_scope=report_scope,
                left_plans=self._plans,
                right_plans=other._plans,
            )

    def _require_mutable(self) -> None:
        """Raise ``DIRegistrationError`` if the registry has already been frozen."""
        if self._frozen:
            msg = "Cannot mutate a frozen DIRegistry"
            raise DIRegistrationError(msg)

    def _require_frozen(self) -> None:
        """Raise ``DIRegistrationError`` if the registry has not yet been frozen."""
        if not self._frozen:
            msg = "DIRegistry must be frozen before accessing compiled plans"
            raise DIRegistrationError(msg)

    def _validate_provider_scope(self, key: DependencyKey, provider: Provider) -> None:
        """Verify that ``provider.scope`` exists in this registry's scope chain."""
        if provider.scope not in self._scope_indices:
            msg = f"Unknown scope {provider.scope!r} for provider {format_dependency_key(key)}; valid scopes: {self._scopes!r}"
            raise DIRegistrationError(msg)


def coerce_dependencies(
    dependencies: Mapping[DependencyKey, Provider | Callable[..., Any]] | Sequence[Provider] | None,
) -> dict[DependencyKey, Provider]:
    """Normalize a mapping or sequence of dependency declarations into a key-to-Provider dict."""
    if dependencies is None:
        return {}

    result: dict[DependencyKey, Provider] = {}
    if isinstance(dependencies, Mapping):
        for key, value in dependencies.items():
            _validate_dependency_key(key)
            if isinstance(value, Provider):
                resolved = _rekey_provider(key, value)
            elif callable(value):
                resolved = Provider(dependency=value, key=key)
            else:
                msg = f"Provider for key {format_dependency_key(key)} must be a Provider or callable, got {value!r}"
                raise DIRegistrationError(msg)
            result[resolved.resolved_key] = resolved
        return result

    if isinstance(dependencies, Sequence) and not isinstance(dependencies, (str, bytes, bytearray)):
        for item in dependencies:
            if not isinstance(item, Provider):
                msg = f"Sequence dependency entries must be Provider instances, got {item!r}"
                raise DIRegistrationError(msg)
            result[item.resolved_key] = item
        return result

    msg = f"Dependencies must be a mapping or sequence of Provider instances, got {type(dependencies).__name__}"
    raise DIRegistrationError(msg)


def _validate_scopes(scopes: Sequence[str]) -> tuple[str, ...]:
    """Validate that ``scopes`` is a non-empty sequence of unique non-empty scope names."""
    if isinstance(scopes, (str, bytes, bytearray)):
        msg = "scopes must be a sequence of scope names, not a string"
        raise DIRegistrationError(msg)
    scope_tuple = tuple(scopes)
    if not scope_tuple:
        msg = "scopes must not be empty"
        raise DIRegistrationError(msg)
    seen: set[str] = set()
    for name in scope_tuple:
        if not isinstance(name, str) or not name:
            msg = f"Each scope name must be a non-empty string, got {name!r}"
            raise DIRegistrationError(msg)
        if name in seen:
            msg = f"Duplicate scope name {name!r} in scopes {scope_tuple!r}"
            raise DIRegistrationError(msg)
        seen.add(name)
    return scope_tuple


def _dedupe_plugins(existing: Sequence[Any], added: Sequence[Any]) -> tuple[Any, ...]:
    """Merge plugin sequences while deduplicating instances by object identity."""
    seen: set[int] = set()
    merged: list[Any] = []
    for plugin in (*existing, *added):
        plugin_id = id(plugin)
        if plugin_id in seen:
            continue
        seen.add(plugin_id)
        merged.append(plugin)
    return tuple(merged)


def _validate_dependency_key(key: Any) -> None:
    """Validate that ``key`` is a non-empty string or Python type."""
    if isinstance(key, type):
        return
    if isinstance(key, str) and key:
        return
    msg = f"Dependency key must be a non-empty str or type, got {key!r}"
    raise DIRegistrationError(msg)


def _rekey_provider(
    key: DependencyKey,
    provider: Provider,
    *,
    scope: str | None = None,
) -> Provider:
    """Return ``provider`` bound to ``key`` and optional ``scope``, preserving identity when unchanged."""
    target_scope = scope if scope is not None else provider.scope
    if provider.resolved_key == key and provider.scope == target_scope:
        return provider
    if provider.is_seed:
        return Provider.seed(key, scope=target_scope)
    target_kind: DependencyKind = "type" if isinstance(key, type) else "named"
    return Provider(
        dependency=provider.dependency,
        key=key,
        kind=target_kind,
        scope=target_scope,
        sync_to_thread=provider.sync_to_thread,
        use_cache=provider.use_cache,
        return_type=provider.return_type,
    )


def _coerce_single_registration(
    key_or_provider: DependencyKey | Provider,
    provider: Provider | Callable[..., Any] | None,
    *,
    scope: str | None,
) -> Provider:
    """Normalize ``DIRegistry.register(...)`` arguments into a single ``Provider``."""
    if isinstance(key_or_provider, Provider):
        if provider is not None:
            msg = "Cannot pass both a Provider instance and a second provider argument to register()"
            raise DIRegistrationError(msg)
        if scope is not None and scope != key_or_provider.scope:
            return _rekey_provider(key_or_provider.resolved_key, key_or_provider, scope=scope)
        return key_or_provider

    if provider is None:
        if callable(key_or_provider):
            return Provider(dependency=key_or_provider, scope=scope if scope is not None else "handler")
        msg = f"register() requires a provider callable or Provider instance for key {key_or_provider!r}"
        raise DIRegistrationError(msg)

    _validate_dependency_key(key_or_provider)
    if isinstance(provider, Provider):
        return _rekey_provider(key_or_provider, provider, scope=scope)
    if callable(provider):
        return Provider(
            dependency=provider,
            key=key_or_provider,
            scope=scope if scope is not None else "handler",
        )
    msg = f"Provider for key {format_dependency_key(key_or_provider)} must be a Provider or callable, got {provider!r}"
    raise DIRegistrationError(msg)


def _match_seed_key(annotation: Any, providers: Mapping[DependencyKey, Provider]) -> DependencyKey | None:
    """Match a bare type or Optional type annotation against registered ``is_seed=True`` providers."""
    candidate = unwrap_optional_type(annotation)
    if isinstance(candidate, type):
        provider = providers.get(candidate)
        if provider is not None and provider.is_seed:
            return candidate
    return None


def _build_seed_spec(binding: DependencyBinding, seed_key: DependencyKey) -> tuple[str, DependencyKey, int, Any]:
    """Compile the absent-seed fallback policy for one seed parameter binding."""
    allows_none = unwrap_optional_type(binding.annotation) is not binding.annotation
    if binding.has_default and binding.default_factory is not None:
        return (binding.name, seed_key, 2, None)
    if binding.has_default:
        return (binding.name, seed_key, 1, binding.default)
    if allows_none:
        return (binding.name, seed_key, 1, None)
    return (binding.name, seed_key, 0, None)


def _providers_equivalent(left: Provider, right: Provider) -> bool:
    """Return True when two providers share identical scope, execution flags, and callable identity."""
    if left is right:
        return True
    if (
        left.resolved_key != right.resolved_key
        or left.scope != right.scope
        or left.is_seed != right.is_seed
        or left.use_cache != right.use_cache
        or left.sync_to_thread != right.sync_to_thread
    ):
        return False
    if left.dependency is right.dependency:
        return True
    if inspect.ismethod(left.dependency) and inspect.ismethod(right.dependency):
        return (
            left.dependency.__self__ is right.dependency.__self__
            and left.dependency.__func__ is right.dependency.__func__
        )
    return False


def _defaults_equal(left: Any, right: Any) -> bool:
    """Return True when two parameter default values match by identity or typed equality."""
    if left is right:
        return True
    if type(left) is not type(right):
        return False
    try:
        return bool(left == right)
    except Exception:
        return False


def _assert_subgraph_equivalent(
    *,
    root_key: DependencyKey,
    report_scope: str,
    left_plans: Mapping[DependencyKey, ProviderPlan],
    right_plans: Mapping[DependencyKey, ProviderPlan],
) -> None:
    """Verify that the transitive dependency subgraph of ``root_key`` matches across two registries."""
    stack: list[DependencyKey] = [root_key]
    visited: set[DependencyKey] = set()

    while stack:
        current = stack.pop()
        if current in visited:
            continue
        visited.add(current)

        left_plan = left_plans.get(current)
        right_plan = right_plans.get(current)
        if left_plan is None or right_plan is None:
            raise DIDivergenceError(root_key, report_scope)
        if not _providers_equivalent(left_plan.provider, right_plan.provider):
            raise DIDivergenceError(root_key, report_scope)
        if (
            left_plan.dep_params != right_plan.dep_params
            or left_plan.seed_params != right_plan.seed_params
            or len(left_plan.seed_specs) != len(right_plan.seed_specs)
            or left_plan.request_params != right_plan.request_params
            or len(left_plan.default_params) != len(right_plan.default_params)
        ):
            raise DIDivergenceError(root_key, report_scope)
        for (l_name, l_key, l_mode, l_val), (r_name, r_key, r_mode, r_val) in zip(
            left_plan.seed_specs,
            right_plan.seed_specs,
            strict=True,
        ):
            if l_name != r_name or l_key != r_key or l_mode != r_mode or not _defaults_equal(l_val, r_val):
                raise DIDivergenceError(root_key, report_scope)
        for (l_name, l_val), (r_name, r_val) in zip(
            left_plan.default_params,
            right_plan.default_params,
            strict=True,
        ):
            if l_name != r_name or not _defaults_equal(l_val, r_val):
                raise DIDivergenceError(root_key, report_scope)

        for _, dep_key in left_plan.dep_params:
            stack.append(dep_key)
        for _, seed_key in left_plan.seed_params:
            stack.append(seed_key)
