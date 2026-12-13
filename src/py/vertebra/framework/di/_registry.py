"""Frozen DI v3 dependency registry, graph compilation, divergence checking, and startup validation."""

from __future__ import annotations

import graphlib
import inspect
import warnings
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal

import msgspec

from vertebra.framework import params as params_module
from vertebra.framework.di._core import (
    DEFAULT_SCOPES,
    CaptiveDependencyError,
    CircularDependencyError,
    DependencyBinding,
    DependencyKey,
    DependencyKind,
    DIRegistrationError,
    DivergenceError,
    DivergenceWarning,
    InjectionTarget,
    MissingProviderError,
    Provider,
    ProviderKind,
    ScopeMismatchError,
    format_dependency_key,
    inspect_callable_bindings,
    unwrap_optional_type,
)

if TYPE_CHECKING:
    from vertebra.framework.params import ParamDeclaration

__all__ = (
    "DIRegistry",
    "ProviderPlan",
    "ValueGraphDivergence",
    "check_divergence",
    "coerce_dependencies",
)


class ValueGraphDivergence(msgspec.Struct, frozen=True):
    """Structured record describing a provider graph mismatch across two registries in a shared scope."""

    key: DependencyKey
    """Root provider key whose shared-scope subgraph diverged."""
    scope: str
    """Shared scope name where the divergence was detected."""
    left_registry: str | None = None
    """Optional name of the first compared registry."""
    right_registry: str | None = None
    """Optional name of the second compared registry."""
    divergent_key: DependencyKey | None = None
    """Specific dependency key inside the subgraph where the mismatch occurred."""
    reason: str = ""
    """Human-readable explanation of the mismatch."""


class ProviderPlan(msgspec.Struct, frozen=True):
    """Compiled dependency resolution plan for a single registered provider.

    ``default_params`` lists only static defaults. A parameter whose default comes from a ``msgspec.Struct``
    field factory is left out, so the provider callable builds that default itself on every call. The same
    holds for an absent request parameter whose ``ParamDeclaration`` carries a ``default_factory``.
    ``seed_specs`` pairs each entry in ``seed_params`` with its absence policy ``(name, key, mode, fallback)``
    where ``mode`` is ``0`` for required seeds, ``1`` for static default or ``Optional`` fallback, and ``2``
    when the argument should be omitted so a struct ``default_factory`` runs.
    """

    key: DependencyKey
    """Canonical registry key for this provider."""
    provider: Provider
    """Immutable ``Provider`` descriptor bound to ``key``."""
    scope_index: int
    """Numeric position of ``provider.scope`` in the owning registry's scope chain."""
    bindings: tuple[DependencyBinding, ...]
    """Precomputed parameter bindings inspected from ``provider.fn``."""
    dep_params: tuple[tuple[str, DependencyKey], ...]
    """Non-seed dependency parameters as ``(param_name, dependency_key)`` pairs."""
    seed_params: tuple[tuple[str, DependencyKey], ...]
    """Seed parameters as ``(param_name, seed_key)`` pairs."""
    request_params: tuple[ParamDeclaration, ...]
    """Explicit request parameters extracted from the provider signature."""
    default_params: tuple[tuple[str, Any], ...]
    """Static default parameter values as ``(param_name, default_value)`` pairs."""
    is_subgraph_async: bool
    """True when this provider or any transitive dependency requires async resolution."""
    is_subgraph_generator: bool
    """True when this provider or any transitive dependency registers a generator teardown."""
    requires_thread: bool
    """True when this provider or any transitive dependency opts into ``sync_to_thread``."""
    seed_specs: tuple[tuple[str, DependencyKey, int, Any], ...] = ()
    """Absence fallback policies for each entry in ``seed_params``."""
    has_params: bool = False
    """True when calling the provider requires keyword arguments."""
    context_param: str | None = None
    """Name of the parameter receiving the provider's owning scope."""
    is_subgraph_context_aware: bool = False
    """True when this provider or any transitive dependency takes a DIContext."""


class DIRegistry:
    """Dependency registry supporting layered merging, graph compilation, and startup validation."""

    __slots__ = (
        "_di_plugins",
        "_frozen",
        "_name",
        "_plans",
        "_plans_view",
        "_providers",
        "_providers_view",
        "_scope_indices",
        "_scope_seeds",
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
        name: str | None = None,
    ) -> None:
        """Initialize a mutable dependency registry, optionally inheriting from a parent registry."""
        resolved_scopes = (
            parent._scopes if (parent is not None and scopes is DEFAULT_SCOPES) else self._validate_scopes(scopes)
        )
        self._name: str | None = name
        self._scopes: tuple[str, ...] = resolved_scopes
        self._scope_indices: dict[str, int] = {scope_name: idx for idx, scope_name in enumerate(resolved_scopes)}
        self._scope_seeds: dict[int, frozenset[DependencyKey]] = {}
        self._di_plugins: tuple[Any, ...] = self._dedupe_plugins(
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
    def name(self) -> str | None:
        """Optional diagnostic name assigned to this registry."""
        return self._name

    @property
    def scopes(self) -> tuple[str, ...]:
        """Ordered scope chain from outermost to innermost."""
        return self._scopes

    @property
    def is_frozen(self) -> bool:
        """Whether the dependency graph has been validated and frozen."""
        return self._frozen

    @property
    def providers(self) -> MappingProxyType[DependencyKey, Provider]:
        """Read-only view of registered providers keyed by ``DependencyKey``."""
        return self._providers_view

    @property
    def plans(self) -> MappingProxyType[DependencyKey, ProviderPlan]:
        """Read-only view of compiled ``ProviderPlan`` descriptors."""
        return self._plans_view

    @property
    def topological_order(self) -> tuple[DependencyKey, ...]:
        """Dependency keys ordered with dependencies before dependents."""
        return self._topological_order

    @property
    def di_plugins(self) -> tuple[Any, ...]:
        """Deduplicated sequence of DI plugins registered on this registry."""
        return self._di_plugins

    def get_provider(self, key: DependencyKey) -> Provider | None:
        """Return the registered ``Provider`` for ``key``, or ``None`` if absent."""
        return self._providers.get(key)

    def scope_seeds(self, scope_index: int) -> frozenset[DependencyKey]:
        """Return the frozen set of seed keys declared for ``scope_index``."""
        self._require_frozen()
        return self._scope_seeds.get(scope_index, _EMPTY_SEED_SET)

    def register(
        self,
        key_or_provider: DependencyKey | Provider | Callable[..., Any],
        provider: Provider | Callable[..., Any] | None = None,
        *,
        scope: str | None = None,
    ) -> Provider:
        """Register a single provider or callable under an explicit or inferred key."""
        self._require_mutable()
        resolved = self._coerce_single_registration(key_or_provider, provider, scope=scope)
        self._validate_provider_scope(resolved.resolved_key, resolved)
        self._providers[resolved.resolved_key] = resolved
        return resolved

    def register_callable(
        self,
        fn: Callable[..., Any],
        *,
        key: DependencyKey | None = None,
        kind: DependencyKind | None = None,
        scope: str = "handler",
        sync_to_thread: bool | None = None,
        signature: inspect.Signature | None = None,
    ) -> Provider:
        """Wrap ``fn`` in a ``Provider`` and register it on this registry."""
        self._require_mutable()
        resolved = Provider(
            fn=fn,
            kind=kind,
            scope=scope,
            key=key,
            sync_to_thread=sync_to_thread,
            signature=signature,
        )
        _require_resolved_provider_key(resolved)
        self._validate_provider_scope(resolved.resolved_key, resolved)
        self._providers[resolved.resolved_key] = resolved
        return resolved

    def register_seed(self, key: DependencyKey, scope: str = "request") -> Provider:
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
        name: str | None = None,
    ) -> DIRegistry:
        """Create a new mutable child registry inheriting this registry's providers and plugins."""
        return DIRegistry(
            overrides,
            scopes=self._scopes,
            di_plugins=di_plugins,
            parent=self,
            name=name,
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
        context_param_by_key: dict[DependencyKey, str | None] = {}
        graph_deps_by_key: dict[DependencyKey, list[DependencyKey]] = {}
        seeds_by_scope: dict[int, set[DependencyKey]] = {}
        request_scope_index = self._scope_indices.get("request")

        for key, provider in self._providers.items():
            scope_index = self._scope_indices[provider.scope]
            if provider.is_seed or provider.fn is None:
                bindings_by_key[key] = ()
                dep_params_by_key[key] = ()
                seed_params_by_key[key] = ()
                seed_specs_by_key[key] = ()
                request_params_by_key[key] = ()
                default_params_by_key[key] = ()
                graph_deps_by_key[key] = []
                context_param_by_key[key] = None
                seeds_by_scope.setdefault(scope_index, set()).add(key)
                continue

            (
                bindings_by_key[key],
                dep_params_by_key[key],
                seed_params_by_key[key],
                seed_specs_by_key[key],
                request_params_by_key[key],
                default_params_by_key[key],
                graph_deps_by_key[key],
                context_param_by_key[key],
            ) = self._resolve_provider_dependencies(key, provider, scope_index, request_scope_index)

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
            seed_entries = seed_params_by_key[key]
            request_entries = request_params_by_key[key]
            default_entries = default_params_by_key[key]
            context_param = context_param_by_key[key]
            compiled_plans[key] = ProviderPlan(
                key=key,
                provider=provider,
                scope_index=self._scope_indices[provider.scope],
                bindings=bindings_by_key[key],
                dep_params=dep_entries,
                seed_params=seed_entries,
                request_params=request_entries,
                default_params=default_entries,
                is_subgraph_async=is_subgraph_async,
                is_subgraph_generator=is_subgraph_generator,
                requires_thread=requires_thread,
                seed_specs=seed_specs_by_key[key],
                has_params=bool(
                    dep_entries or seed_entries or request_entries or default_entries or context_param is not None
                ),
                context_param=context_param,
                is_subgraph_context_aware=context_param is not None
                or any(child.is_subgraph_context_aware for child in child_plans),
            )

        self._plans.clear()
        self._plans.update(compiled_plans)
        self._scope_seeds = {idx: frozenset(keys) for idx, keys in seeds_by_scope.items()}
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

    def check_target(
        self,
        target: InjectionTarget | Callable[..., Any],
        *,
        scope: str | None = None,
    ) -> InjectionTarget:
        """Validate that every required dependency on ``target`` is registered and reachable from its scope."""
        self._require_frozen()
        if isinstance(target, InjectionTarget):
            resolved_target = target
        else:
            seed_keys = [key for key, prov in self._providers.items() if prov.is_seed]
            resolved_target = InjectionTarget.from_callable(
                target,
                scope=scope if scope is not None else self._scopes[-1],
                di_plugins=self._di_plugins,
                seed_keys=seed_keys,
            )

        target_scope = scope if scope is not None else resolved_target.scope
        target_scope_index = self._scope_indices.get(target_scope)
        if target_scope_index is None:
            msg = f"Unknown scope {target_scope!r}; valid scopes: {self._scopes!r}"
            raise ScopeMismatchError(msg)

        request_scope_index = self._scope_indices.get("request")
        for param in resolved_target.parameters:
            provider = self._providers.get(param.key)
            if provider is None:
                if param.has_default or param.is_optional:
                    continue
                raise MissingProviderError(
                    param.key,
                    consumer=f"{resolved_target.name} parameter {param.name!r}",
                )
            provider_scope_index = self._scope_indices[provider.scope]
            if target_scope_index < provider_scope_index:
                raise CaptiveDependencyError(resolved_target.name, target_scope, param.key, provider.scope)

        if (
            resolved_target.request_parameters
            and request_scope_index is not None
            and target_scope_index < request_scope_index
        ):
            first_req = resolved_target.request_parameters[0]
            raise CaptiveDependencyError(
                resolved_target.name,
                target_scope,
                f"{first_req.location}:{first_req.wire_name}",
                "request",
            )

        return resolved_target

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
            raise ScopeMismatchError(msg)

        if parent_scope is not None:
            parent_index = self._scope_indices.get(parent_scope)
            if parent_index is None:
                msg = f"Unknown parent scope {parent_scope!r}; valid scopes: {self._scopes!r}"
                raise ScopeMismatchError(msg)
            if scope_index <= parent_index:
                msg = (
                    f"Scope {scope!r} (index {scope_index}) must be narrower than "
                    f"parent scope {parent_scope!r} (index {parent_index})"
                )
                raise ScopeMismatchError(msg)

        for seed_key in seed_keys:
            provider = self._providers.get(seed_key)
            if provider is not None and provider.is_seed and provider.scope != scope:
                msg = (
                    f"Seed {format_dependency_key(seed_key)} belongs to scope {provider.scope!r} "
                    f"and cannot be seeded in scope {scope!r}"
                )
                raise ScopeMismatchError(msg)

        return scope_index

    def is_pure_sync_no_gen(self, keys: Sequence[DependencyKey]) -> bool:
        """Return True when every key supports synchronous resolution without a scope object."""
        self._require_frozen()
        for key in keys:
            plan = self.get_plan(key)
            if (
                plan.is_subgraph_async
                or plan.is_subgraph_generator
                or plan.is_subgraph_context_aware
                or plan.requires_thread
            ):
                return False
        return True

    def resolve_callable_bindings(
        self,
        fn: Callable[..., Any],
        *,
        signature: inspect.Signature | None = None,
        hints: Mapping[str, Any] | None = None,
    ) -> tuple[DependencyBinding, ...]:
        """Resolve bindings using this registry's DI plugins or a supplied signature and hints."""
        return inspect_callable_bindings(fn, di_plugins=self._di_plugins, signature=signature, hints=hints)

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
        ignore: Collection[DependencyKey] = (),
    ) -> None:
        """Raise ``DivergenceError`` if two frozen registries disagree on providers in ``shared_scopes``."""
        check_divergence(
            (self, other),
            shared_scopes=shared_scopes,
            on_divergence="raise",
            ignore=ignore,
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
            msg = (
                f"Unknown scope {provider.scope!r} for provider {format_dependency_key(key)}; "
                f"valid scopes: {self._scopes!r}"
            )
            raise DIRegistrationError(msg)

    def _resolve_provider_dependencies(
        self,
        key: DependencyKey,
        provider: Provider,
        scope_index: int,
        request_scope_index: int | None,
    ) -> tuple[
        tuple[DependencyBinding, ...],
        tuple[tuple[str, DependencyKey], ...],
        tuple[tuple[str, DependencyKey], ...],
        tuple[tuple[str, DependencyKey, int, Any], ...],
        tuple[ParamDeclaration, ...],
        tuple[tuple[str, Any], ...],
        list[DependencyKey],
        str | None,
    ]:
        if provider.fn is None:
            return (), (), (), (), (), (), [], None

        bindings = self.resolve_callable_bindings(provider.fn, signature=provider.signature)
        dep_params: list[tuple[str, DependencyKey]] = []
        seed_params: list[tuple[str, DependencyKey]] = []
        seed_specs: list[tuple[str, DependencyKey, int, Any]] = []
        request_params: list[ParamDeclaration] = []
        default_params: list[tuple[str, Any]] = []
        graph_deps: list[DependencyKey] = []
        context_param: str | None = None

        for binding in bindings:
            if binding.is_variadic:
                msg = f"Provider {format_dependency_key(key)} cannot declare variadic parameter {binding.name!r}"
                raise DIRegistrationError(msg)

            if binding.marker is None and _is_di_context_annotation(binding.annotation):
                if context_param is not None:
                    msg = f"Provider {format_dependency_key(key)} declares more than one DIContext parameter"
                    raise DIRegistrationError(msg)
                context_param = binding.name
                continue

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
                    seed_specs.append(self._build_seed_spec(binding, dep_key))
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
                seed_specs.append(self._build_seed_spec(binding, seed_key))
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

        return (
            bindings,
            tuple(dep_params),
            tuple(seed_params),
            tuple(seed_specs),
            tuple(request_params),
            tuple(default_params),
            graph_deps,
            context_param,
        )

    @staticmethod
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
            raw_name: Any = name
            if not isinstance(raw_name, str) or not raw_name:
                msg = f"Each scope name must be a non-empty string, got {raw_name!r}"
                raise DIRegistrationError(msg)
            if name in seen:
                msg = f"Duplicate scope name {name!r} in scopes {scope_tuple!r}"
                raise DIRegistrationError(msg)
            seen.add(name)
        return scope_tuple

    @staticmethod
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

    @staticmethod
    def _coerce_single_registration(
        key_or_provider: DependencyKey | Provider | Callable[..., Any],
        provider: Provider | Callable[..., Any] | None,
        *,
        scope: str | None,
    ) -> Provider:
        """Normalize ``DIRegistry.register(...)`` arguments into a single ``Provider``."""
        if isinstance(key_or_provider, Provider):
            if provider is not None:
                msg = "Cannot pass both a Provider instance and a second provider argument to register()"
                raise DIRegistrationError(msg)
            _require_resolved_provider_key(key_or_provider)
            if scope is not None and scope != key_or_provider.scope:
                return _rekey_provider(key_or_provider.resolved_key, key_or_provider, scope=scope)
            return key_or_provider

        if provider is None:
            if callable(key_or_provider):
                resolved = Provider(fn=key_or_provider, scope=scope if scope is not None else "handler")
                _require_resolved_provider_key(resolved)
                return resolved
            msg = f"register() requires a provider callable or Provider instance for key {key_or_provider!r}"
            raise DIRegistrationError(msg)

        validated_key = _validate_dependency_key(key_or_provider)
        raw_provider: object = provider
        if isinstance(raw_provider, Provider):
            return _rekey_provider(validated_key, raw_provider, scope=scope)
        if callable(raw_provider):
            return Provider(
                fn=raw_provider,
                key=validated_key,
                scope=scope if scope is not None else "handler",
            )
        msg = f"Provider for key {format_dependency_key(validated_key)} must be a Provider or callable, got {raw_provider!r}"
        raise DIRegistrationError(msg)

    @staticmethod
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


def check_divergence(
    registries: Sequence[DIRegistry],
    *,
    shared_scopes: Sequence[str] | None = None,
    on_divergence: Literal["raise", "warn", "return"] = "return",
    ignore: Collection[DependencyKey] = (),
) -> tuple[ValueGraphDivergence, ...]:
    """Compare frozen ``DIRegistry`` instances for shared-scope provider graph divergence."""
    if len(registries) < 2:
        for reg in registries:
            reg._require_frozen()
        return ()

    if shared_scopes is not None and isinstance(shared_scopes, (str, bytes, bytearray)):
        msg = "shared_scopes must be a sequence of scope names, not a string"
        raise DIRegistrationError(msg)

    for reg in registries:
        reg._require_frozen()

    ignore_set = frozenset(ignore)
    findings: list[ValueGraphDivergence] = []

    for left_idx in range(len(registries)):
        left = registries[left_idx]
        for right_idx in range(left_idx + 1, len(registries)):
            right = registries[right_idx]
            if shared_scopes is None:
                target_scopes = left._scopes[:-1]
            else:
                target_scopes = tuple(shared_scopes)
                for scope_name in target_scopes:
                    if scope_name not in left._scope_indices or scope_name not in right._scope_indices:
                        msg = f"Shared scope {scope_name!r} is not defined in both registries"
                        raise ScopeMismatchError(msg)

            shared_scope_set = frozenset(target_scopes)
            if not shared_scope_set:
                continue

            for key in left._topological_order:
                if key in ignore_set:
                    continue
                right_plan = right._plans.get(key)
                if right_plan is None:
                    continue
                left_plan = left._plans[key]
                left_in_shared = left_plan.provider.scope in shared_scope_set
                right_in_shared = right_plan.provider.scope in shared_scope_set
                if not (left_in_shared or right_in_shared):
                    continue

                report_scope = left_plan.provider.scope if left_in_shared else right_plan.provider.scope
                mismatch = _find_subgraph_divergence(
                    root_key=key,
                    report_scope=report_scope,
                    left=left,
                    right=right,
                )
                if mismatch is not None:
                    findings.append(mismatch)

    result = tuple(findings)
    if result:
        summary = _format_divergences(result)
        if on_divergence == "raise":
            first = result[0]
            raise DivergenceError(first.key, first.scope, message=summary, divergences=result)
        if on_divergence == "warn":
            warnings.warn(summary, DivergenceWarning, stacklevel=2)
    return result


def coerce_dependencies(
    dependencies: Mapping[DependencyKey, Provider | Callable[..., Any]] | Sequence[Provider] | None,
) -> dict[DependencyKey, Provider]:
    """Normalize a mapping or sequence of dependency declarations into a key-to-Provider dict."""
    if dependencies is None:
        return {}

    raw_dependencies: Any = dependencies
    result: dict[DependencyKey, Provider] = {}
    if isinstance(raw_dependencies, Mapping):
        for key, value in raw_dependencies.items():
            validated_key = _validate_dependency_key(key)
            if isinstance(value, Provider):
                resolved = _rekey_provider(validated_key, value)
            elif callable(value):
                resolved = Provider(fn=value, key=validated_key)
            else:
                msg = (
                    f"Provider for key {format_dependency_key(validated_key)} "
                    f"must be a Provider or callable, got {value!r}"
                )
                raise DIRegistrationError(msg)
            result[resolved.resolved_key] = resolved
        return result

    if isinstance(raw_dependencies, Sequence) and not isinstance(raw_dependencies, (str, bytes, bytearray)):
        for item in raw_dependencies:
            if not isinstance(item, Provider):
                msg = f"Sequence dependency entries must be Provider instances, got {item!r}"
                raise DIRegistrationError(msg)
            _require_resolved_provider_key(item)
            result[item.resolved_key] = item
        return result

    msg = f"Dependencies must be a mapping or sequence of Provider instances, got {type(raw_dependencies).__name__}"
    raise DIRegistrationError(msg)


_EMPTY_SEED_SET: frozenset[DependencyKey] = frozenset()


def _validate_dependency_key(key: Any) -> DependencyKey:
    """Validate that ``key`` is a non-empty string or Python type and return it."""
    if isinstance(key, type):
        return key
    if isinstance(key, str) and key:
        return key
    msg = f"Dependency key must be a non-empty str or type, got {key!r}"
    raise DIRegistrationError(msg)


def _require_resolved_provider_key(provider: Provider) -> None:
    """Reject a provider whose key was deferred because its callable is anonymous."""
    if provider.resolved_key == "":
        msg = f"Cannot infer named key for anonymous provider {provider.fn!r}; pass key= explicitly"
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
    target_kind = ProviderKind.TYPE if isinstance(key, type) else ProviderKind.NAMED
    return Provider(
        fn=provider.fn,
        kind=target_kind,
        scope=target_scope,
        key=key,
        sync_to_thread=provider.sync_to_thread,
        signature=provider.signature,
        return_type=provider.return_type,
    )


def _is_di_context_annotation(annotation: Any) -> bool:
    """Recognize DIContext and its optional form without importing the runtime context."""
    inner = unwrap_optional_type(annotation)
    return isinstance(inner, type) and getattr(inner, "__vertebra_di_context__", False) is True


def _match_seed_key(annotation: Any, providers: Mapping[DependencyKey, Provider]) -> DependencyKey | None:
    """Match a bare type or Optional type annotation against registered ``is_seed=True`` providers."""
    candidate = unwrap_optional_type(annotation)
    if isinstance(candidate, type):
        provider = providers.get(candidate)
        if provider is not None and provider.is_seed:
            return candidate
    return None


def _providers_equivalent(left: Provider, right: Provider) -> bool:
    """Return True when two providers share identical scope, execution flags, and callable identity."""
    if left is right:
        return True
    if (
        left.resolved_key != right.resolved_key
        or left.scope != right.scope
        or left.is_seed != right.is_seed
        or left.sync_to_thread != right.sync_to_thread
    ):
        return False
    if left.fn is right.fn:
        return True
    if inspect.ismethod(left.fn) and inspect.ismethod(right.fn):
        return left.fn.__self__ is right.fn.__self__ and left.fn.__func__ is right.fn.__func__
    return False


def _defaults_equal(left: Any, right: Any) -> bool:
    """Return True when two parameter default values match by identity or typed equality."""
    if left is right:
        return True
    if type(left) is not type(right):
        return False
    try:
        return bool(left == right)
    except (TypeError, ValueError, AttributeError):
        return False


def _find_subgraph_divergence(
    *,
    root_key: DependencyKey,
    report_scope: str,
    left: DIRegistry,
    right: DIRegistry,
) -> ValueGraphDivergence | None:
    """Return a ``ValueGraphDivergence`` if the transitive subgraph of ``root_key`` differs."""
    left_plans = left._plans
    right_plans = right._plans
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
            return ValueGraphDivergence(
                key=root_key,
                scope=report_scope,
                left_registry=left._name,
                right_registry=right._name,
                divergent_key=current,
                reason=f"missing provider for {format_dependency_key(current)}",
            )
        if not _providers_equivalent(left_plan.provider, right_plan.provider):
            return ValueGraphDivergence(
                key=root_key,
                scope=report_scope,
                left_registry=left._name,
                right_registry=right._name,
                divergent_key=current,
                reason=f"provider definition differs for {format_dependency_key(current)}",
            )
        if (
            left_plan.dep_params != right_plan.dep_params
            or left_plan.seed_params != right_plan.seed_params
            or len(left_plan.seed_specs) != len(right_plan.seed_specs)
            or left_plan.request_params != right_plan.request_params
            or len(left_plan.default_params) != len(right_plan.default_params)
        ):
            return ValueGraphDivergence(
                key=root_key,
                scope=report_scope,
                left_registry=left._name,
                right_registry=right._name,
                divergent_key=current,
                reason=f"dependency bindings differ for {format_dependency_key(current)}",
            )
        for (l_name, l_key, l_mode, l_val), (r_name, r_key, r_mode, r_val) in zip(
            left_plan.seed_specs,
            right_plan.seed_specs,
            strict=True,
        ):
            if l_name != r_name or l_key != r_key or l_mode != r_mode or not _defaults_equal(l_val, r_val):
                return ValueGraphDivergence(
                    key=root_key,
                    scope=report_scope,
                    left_registry=left._name,
                    right_registry=right._name,
                    divergent_key=current,
                    reason=f"seed parameter {l_name!r} differs for {format_dependency_key(current)}",
                )
        for (l_name, l_val), (r_name, r_val) in zip(
            left_plan.default_params,
            right_plan.default_params,
            strict=True,
        ):
            if l_name != r_name or not _defaults_equal(l_val, r_val):
                return ValueGraphDivergence(
                    key=root_key,
                    scope=report_scope,
                    left_registry=left._name,
                    right_registry=right._name,
                    divergent_key=current,
                    reason=f"default value for {l_name!r} differs for {format_dependency_key(current)}",
                )

        for _, dep_key in left_plan.dep_params:
            stack.append(dep_key)
        for _, seed_key in left_plan.seed_params:
            stack.append(seed_key)

    return None


def _format_divergences(divergences: Sequence[ValueGraphDivergence]) -> str:
    """Format one or more ``ValueGraphDivergence`` entries into a readable message."""
    if len(divergences) == 1:
        item = divergences[0]
        reg_pair = ""
        if item.left_registry or item.right_registry:
            reg_pair = f" between {item.left_registry or '<unnamed>'!r} and {item.right_registry or '<unnamed>'!r}"
        detail = f" ({item.reason})" if item.reason else ""
        return (
            f"Registry divergence{reg_pair} for shared scope {item.scope!r} "
            f"on provider {format_dependency_key(item.key)}{detail}"
        )
    parts = [
        f"{format_dependency_key(item.key)} in scope {item.scope!r}: {item.reason or 'subgraph differs'}"
        for item in divergences
    ]
    return "Registry divergences detected: " + "; ".join(parts)
