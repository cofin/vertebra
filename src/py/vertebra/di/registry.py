"""Frozen DI dependency registry, graph compilation, divergence checking, and startup validation."""

import graphlib
import inspect
import itertools
import warnings
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra.di._helpers import _describe_provider, _format_key, _format_scope_chain
from vertebra.di.core import (
    _DEFAULT_SCOPE,
    DEFAULT_SCOPES,
    CaptiveDependencyError,
    CircularDependencyError,
    DependencyBinding,
    DependencyKey,
    DIRegistrationError,
    DIScopeError,
    DivergenceError,
    DivergenceWarning,
    InjectionTarget,
    MissingProviderError,
    Provider,
    ProviderKind,
    _extract_param_declaration,
    _is_di_context_annotation,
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

type _Predecessors = frozenset[Provider]

_REGISTRY_SEQUENCE: "itertools.count[int]" = itertools.count()
_EMPTY_SEED_SET: frozenset[DependencyKey] = frozenset()


class ValueGraphDivergence(msgspec.Struct, frozen=True):
    """Finding of ``check_divergence`` where a shared provider has differing predecessors."""

    key: DependencyKey
    """Dependency key declared under the shared provider."""
    provider: Provider
    """Shared ``Provider`` instance whose transitive predecessors differ."""
    first_registry: str
    """Name of the first registry where ``provider`` was observed."""
    registry: str
    """Name of the registry whose predecessors diverge from ``first_registry``."""
    bindings: Mapping[DependencyKey, tuple[Provider | None, Provider | None]]
    """Differing predecessor bindings as ``(first, this)`` per key, or ``None`` when unbound."""

    def __str__(self) -> str:
        """Render a diagnostic explanation matching Litestar 3.0 divergence formatting."""
        ours = repr(self.registry)
        theirs = repr(self.first_registry)
        if self.registry == self.first_registry:
            ours += " (this registry)"
            theirs += " (a different registry with the same name)"
        message = (
            f"Provider {_format_key(self.key)} has different predecessors in registry "
            f"{ours} than in registry {theirs}. Resolution would implicitly create two "
            f"distinct values for this key in the same scope ({self.provider.scope!r})."
        )
        message += "\n  Differing predecessors:"
        for dependency_key in sorted(self.bindings, key=_format_key):
            first, this = self.bindings[dependency_key]
            message += (
                f"\n    {_format_key(dependency_key)}:"
                f"\n      in {ours}: {self._describe_binding(this)}"
                f"\n      in {theirs}: {self._describe_binding(first)}"
            )
        message += f"\n  provider: {_describe_provider(self.provider)}"
        message += (
            "\n  If this is acceptable, you can ignore it: "
            f"check_divergence(..., ignore=[{self.key!r}]). "
            f"Otherwise bind these dependencies identically, or declare a distinct "
            f"provider for {_format_key(self.key)}."
        )
        return message

    @staticmethod
    def _describe_binding(binding: Provider | None) -> str:
        if binding is None:
            return "<without provider>"
        return _describe_provider(binding)


class ProviderPlan(msgspec.Struct, frozen=True):
    """Compiled dependency resolution plan for a single registered provider."""

    key: DependencyKey
    provider: Provider
    scope_index: int
    bindings: tuple[DependencyBinding, ...]
    dep_params: tuple[tuple[str, DependencyKey], ...]
    seed_params: tuple[tuple[str, DependencyKey], ...]
    request_params: "tuple[ParamDeclaration, ...]"
    default_params: tuple[tuple[str, Any], ...]
    is_subgraph_async: bool
    is_subgraph_generator: bool
    requires_thread: bool
    seed_specs: tuple[tuple[str, DependencyKey, int, Any], ...] = ()
    has_params: bool = False
    context_param: str | None = None
    is_subgraph_context_aware: bool = False
    cache_key: tuple[Provider, frozenset[Provider]] | None = None
    dep_plans: tuple[tuple[str, "ProviderPlan"], ...] = ()
    seed_plans: tuple[tuple[str, "ProviderPlan", int, Any], ...] = ()


class DIRegistry:
    """Dependency registry supporting Litestar 3.0 graph validation and compiled execution plans."""

    __slots__ = (
        "_created_at",
        "_di_plugins",
        "_frozen",
        "_plans",
        "_plans_view",
        "_predecessors",
        "_providers",
        "_providers_view",
        "_req_param_bindings_cache",
        "_scope_indices",
        "_scope_seeds",
        "_seeds",
        "_seeds_by_scope",
        "_topological_order",
        "name",
        "scopes",
    )

    name: str
    scopes: tuple[str, ...]

    def __init__(
        self,
        name: str,
        providers: Iterable[Provider],
        scopes: Iterable[str] | None = None,
        *,
        di_plugins: Sequence[Any] = (),
        parent: "DIRegistry | None" = None,
        _created_at: int | None = None,
    ) -> None:
        """Initialize a mutable dependency registry matching Litestar 3.0 signature and checks."""
        raw_name: Any = name
        if not isinstance(raw_name, str):
            msg = f"Registry name must be a str, got {type(raw_name).__name__}"
            raise DIRegistrationError(msg)
        resolved_scopes = (
            parent.scopes
            if (parent is not None and scopes is None)
            else (DEFAULT_SCOPES if scopes is None else self._validate_scopes(scopes, name))
        )
        self.name = name
        self.scopes = resolved_scopes
        self._created_at: int = next(_REGISTRY_SEQUENCE) if _created_at is None else _created_at
        self._scope_indices: dict[str, int] = {scope_name: idx for idx, scope_name in enumerate(resolved_scopes)}
        self._scope_seeds: dict[int, frozenset[DependencyKey]] = {}
        self._seeds: dict[DependencyKey, Provider] = {}
        self._seeds_by_scope: dict[str, dict[DependencyKey, Provider]] = {}
        self._predecessors: dict[Provider, _Predecessors] = {}
        self._di_plugins: tuple[Any, ...] = self._dedupe_plugins(
            parent._di_plugins if parent is not None else (), di_plugins
        )
        self._providers: dict[DependencyKey, Provider] = {}
        self._plans: dict[DependencyKey, ProviderPlan] = {}
        self._topological_order: tuple[DependencyKey, ...] = ()
        self._frozen: bool = False
        self._providers_view: MappingProxyType[DependencyKey, Provider] = MappingProxyType(self._providers)
        self._plans_view: MappingProxyType[DependencyKey, ProviderPlan] = MappingProxyType(self._plans)
        self._req_param_bindings_cache: dict[Callable[..., Any], dict[str, tuple[Any, Any]]] = {}

        if parent is not None:
            for key, provider in parent._providers.items():
                self._validate_provider_scope(key, provider)
                self._providers[key] = provider
                if provider.is_seed:
                    self._seeds[key] = provider

        for provider in providers:
            raw_provider: Any = provider
            if not isinstance(raw_provider, Provider):
                msg = f"Registry {name!r} providers entries must be Provider instances, got {raw_provider!r}"
                raise DIRegistrationError(msg)
            self.register(provider)

    def __repr__(self) -> str:
        """Return a diagnostic representation of this registry."""
        return (
            f"<{type(self).__name__} name={self.name!r} providers={len(self._providers)}"
            f" frozen={self._frozen!r} at {id(self):#x}>"
        )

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

    def register(self, provider: Provider, override: bool = False) -> None:
        """Register a ``Provider``, raising on duplicates unless ``override=True``."""
        self._require_mutable()
        raw_provider: Any = provider
        if not isinstance(raw_provider, Provider):
            msg = f"register() expects a Provider instance, got {raw_provider!r}"
            raise DIRegistrationError(msg)
        provider.resolve_signature()
        key = provider.key
        self._validate_provider_scope(key, provider)
        existing = self._providers.get(key)
        if existing is not None and not override:
            msg = (
                f"Cannot register provider {_describe_provider(provider)} at registry "
                f"{self.name!r} for key {_format_key(key)}. Another provider is already "
                f"registered for this key: {_describe_provider(existing)}. "
                "If you wish to override the existing provider, explicitly set 'override=True'"
            )
            raise DIRegistrationError(msg)
        self._providers[key] = provider
        self._seeds.pop(key, None)
        if provider.is_seed:
            self._seeds[key] = provider

    def register_callable(
        self,
        fn: Callable[..., Any],
        key: DependencyKey,
        scope: str | None = None,
        sync_to_thread: bool | None = None,
        override: bool = False,
    ) -> None:
        """Wrap ``fn`` in a ``Provider`` and register it under ``key``."""
        provider = Provider(
            fn,
            scope=_DEFAULT_SCOPE if scope is None else scope,
            key=key,
            sync_to_thread=sync_to_thread,
        )
        self.register(provider, override=override)

    def register_seed(self, key: DependencyKey, scope: str = "request", *, override: bool = True) -> Provider:
        """Register an externally supplied framework seed for ``scope``."""
        seed_provider = Provider.seed(key, scope=scope)
        self.register(seed_provider, override=override)
        return seed_provider

    def register_many(
        self,
        dependencies: Mapping[Any, Provider | Callable[..., Any]] | Iterable[Provider],
        *,
        override: bool = True,
    ) -> None:
        """Register all providers from a mapping or iterable."""
        self._require_mutable()
        coerced = coerce_dependencies(dependencies)
        for key, prov in coerced.items():
            self._validate_provider_scope(key, prov)
        for prov in coerced.values():
            self.register(prov, override=override)

    def merge(
        self,
        overrides: Mapping[Any, Provider | Callable[..., Any]] | Iterable[Provider] | None = None,
        *,
        di_plugins: Sequence[Any] = (),
        name: str | None = None,
    ) -> "DIRegistry":
        """Create a mutable child registry inheriting providers and plugins from this registry."""
        coerced = coerce_dependencies(overrides) if overrides is not None else {}
        outer_scope = self.scopes[0]
        modifies_outer = any(
            prov.scope == outer_scope and self._providers.get(key) is not prov for key, prov in coerced.items()
        )
        created_at = None if modifies_outer else self._created_at
        merged = DIRegistry(
            name if name is not None else self.name,
            (),
            scopes=self.scopes,
            di_plugins=di_plugins,
            parent=self,
            _created_at=created_at,
        )
        if coerced:
            for prov in coerced.values():
                merged.register(prov, override=True)
        return merged

    def predecessors_of(self, provider: Provider) -> _Predecessors:
        """Return transitive predecessor providers of ``provider`` declared in this registry."""
        self.freeze()
        try:
            return self._predecessors[provider]
        except KeyError:
            msg = f"Registry {self.name!r} does not declare {provider!r}, so it names no node for it."
            raise DIRegistrationError(msg) from None

    def freeze(self) -> "DIRegistry":
        """Validate the dependency graph, compute predecessors and plans, and freeze the registry."""
        if self._frozen:
            return self

        for key, provider in self._providers.items():
            if provider.key != key:
                msg = (
                    f"Provider key mismatch. Provider {_describe_provider(provider)} with key "
                    f"{_format_key(provider.key)} registered for {_format_key(key)} in registry {self.name!r}."
                )
                raise DIRegistrationError(msg)

        bindings_by_key: dict[DependencyKey, tuple[DependencyBinding, ...]] = {}
        dep_params_by_key: dict[DependencyKey, tuple[tuple[str, DependencyKey], ...]] = {}
        seed_params_by_key: dict[DependencyKey, tuple[tuple[str, DependencyKey], ...]] = {}
        seed_specs_by_key: dict[DependencyKey, tuple[tuple[str, DependencyKey, int, Any], ...]] = {}
        request_params_by_key: dict[DependencyKey, tuple[ParamDeclaration, ...]] = {}
        default_params_by_key: dict[DependencyKey, tuple[tuple[str, Any], ...]] = {}
        context_param_by_key: dict[DependencyKey, str | None] = {}
        edges: dict[DependencyKey, list[DependencyKey]] = {}
        seeds_by_scope_idx: dict[int, set[DependencyKey]] = {}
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
                edges[key] = []
                context_param_by_key[key] = None
                seeds_by_scope_idx.setdefault(scope_index, set()).add(key)
                continue

            (
                bindings_by_key[key],
                dep_params_by_key[key],
                seed_params_by_key[key],
                seed_specs_by_key[key],
                request_params_by_key[key],
                default_params_by_key[key],
                edges[key],
                context_param_by_key[key],
            ) = self._collect_provider_edges(key, provider, scope_index, request_scope_index)

        try:
            topo_order = tuple(graphlib.TopologicalSorter(edges).static_order())
        except graphlib.CycleError as exc:
            cycle = tuple(reversed(exc.args[1])) if len(exc.args) > 1 else ()
            raise CircularDependencyError(cycle, registry_name=self.name) from exc

        for key, provider in self._providers.items():
            scope_index = self._scope_indices[provider.scope]
            for dependency_key in edges[key]:
                dependency_provider = self._providers.get(dependency_key)
                if dependency_provider is None:
                    raise MissingProviderError(
                        dependency_key,
                        path=(*self._dependency_path(key, edges, topo_order), dependency_key),
                        registry_name=self.name,
                        known_keys=self._providers,
                        required_by=provider,
                    )
                if self._scope_indices[dependency_provider.scope] > scope_index:
                    raise CaptiveDependencyError(
                        key,
                        provider=provider,
                        dependency_key=dependency_key,
                        dependency_provider=dependency_provider,
                        scopes=self.scopes,
                        registry_name=self.name,
                    )

        predecessors: dict[Provider, _Predecessors] = {}
        compiled_plans: dict[DependencyKey, ProviderPlan] = {}
        for key in topo_order:
            provider = self._providers[key]
            beneath: set[Provider] = set()
            for dependency_key in edges[key]:
                bound = self._providers.get(dependency_key)
                if bound is not None:
                    beneath.add(bound)
                    beneath |= predecessors[bound]
            predecessors[provider] = frozenset(beneath)

            dep_entries = dep_params_by_key[key]
            dep_plan_entries = tuple((param_name, compiled_plans[dep_key]) for param_name, dep_key in dep_entries)
            child_plans = [child_plan for _, child_plan in dep_plan_entries]
            is_subgraph_async = provider.is_async or any(child.is_subgraph_async for child in child_plans)
            is_subgraph_generator = (
                provider.is_generator
                or provider.is_async_generator
                or any(child.is_subgraph_generator for child in child_plans)
            )
            self_requires_thread = bool(provider.sync_to_thread) and not provider.is_async and not provider.is_seed
            requires_thread = self_requires_thread or any(child.requires_thread for child in child_plans)
            seed_entries = seed_params_by_key[key]
            seed_spec_entries = seed_specs_by_key[key]
            seed_plan_entries = tuple(
                (param_name, compiled_plans[seed_key], mode, fallback)
                for param_name, seed_key, mode, fallback in seed_spec_entries
            )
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
                seed_specs=seed_spec_entries,
                has_params=bool(
                    dep_entries or seed_entries or request_entries or default_entries or context_param is not None
                ),
                context_param=context_param,
                is_subgraph_context_aware=context_param is not None
                or any(child.is_subgraph_context_aware for child in child_plans),
                cache_key=(provider, predecessors[provider]),
                dep_plans=dep_plan_entries,
                seed_plans=seed_plan_entries,
            )

        self._predecessors = predecessors
        self._plans.clear()
        self._plans.update(compiled_plans)
        self._scope_seeds = {idx: frozenset(keys) for idx, keys in seeds_by_scope_idx.items()}
        self._seeds_by_scope = {
            scope: {k: p for k, p in self._seeds.items() if p.scope == scope} for scope in self.scopes
        }
        self._topological_order = topo_order
        self._frozen = True
        return self

    def get_plan(self, key: DependencyKey) -> ProviderPlan:
        """Return the compiled ``ProviderPlan`` for ``key`` from a frozen registry."""
        self._require_frozen()
        plan = self._plans.get(key)
        if plan is None:
            raise MissingProviderError(key, registry_name=self.name, known_keys=self._providers)
        return plan

    def check_target(self, target: Callable[..., Any]) -> None:
        """Verify that every required dependency of ``target`` is registered."""
        injection_target = InjectionTarget._for_callable(target)
        for dependency in injection_target.dependencies:
            if not dependency.optional and dependency.key not in self._providers:
                raise MissingProviderError(
                    dependency.key,
                    registry_name=self.name,
                    known_keys=self._providers,
                    required_by=injection_target,
                )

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
            msg = f"Registry {self.name!r} has no scope {scope!r}. Known scopes: {_format_scope_chain(self.scopes)}"
            raise DIScopeError(msg)

        if parent_scope is not None:
            parent_index = self._scope_indices.get(parent_scope)
            if parent_index is None:
                msg = (
                    f"Registry {self.name!r} has no parent scope {parent_scope!r}. "
                    f"Known scopes: {_format_scope_chain(self.scopes)}"
                )
                raise DIScopeError(msg)
            if scope_index <= parent_index:
                msg = (
                    f"Cannot enter scope {scope!r} out of order after {parent_scope!r}. "
                    f"scope order: {_format_scope_chain(self.scopes)}"
                )
                raise DIScopeError(msg)

        for seed_key in seed_keys:
            provider = self._providers.get(seed_key)
            if provider is not None and provider.is_seed and provider.scope != scope:
                msg = (
                    f"Seed {format_dependency_key(seed_key)} belongs to scope {provider.scope!r} "
                    f"and cannot be seeded in scope {scope!r}"
                )
                raise DIRegistrationError(msg)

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
    ) -> "tuple[ParamDeclaration, ...]":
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

    def _require_mutable(self) -> None:
        if self._frozen:
            msg = (
                f"Cannot register provider at frozen registry {self.name!r}. "
                "Register all providers before creating a DIContext or calling freeze()."
            )
            raise DIRegistrationError(msg)

    def _require_frozen(self) -> None:
        if not self._frozen:
            msg = f"Registry {self.name!r} must be frozen before accessing compiled plans"
            raise DIRegistrationError(msg)

    def _validate_provider_scope(self, key: DependencyKey, provider: Provider) -> None:
        if provider.scope not in self._scope_indices:
            msg = (
                f"Unknown scope {provider.scope!r}. Cannot register provider "
                f"{_describe_provider(provider)} with scope {provider.scope!r} on "
                f"registry {self.name!r} with declared scopes {_format_scope_chain(self.scopes)}"
            )
            raise DIRegistrationError(msg)

    def _collect_provider_edges(
        self,
        key: DependencyKey,
        provider: Provider,
        scope_index: int,
        request_scope_index: int | None,
    ) -> "tuple[tuple[DependencyBinding, ...], tuple[tuple[str, DependencyKey], ...], tuple[tuple[str, DependencyKey], ...], tuple[tuple[str, DependencyKey, int, Any], ...], tuple[ParamDeclaration, ...], tuple[tuple[str, Any], ...], list[DependencyKey], str | None]":
        if provider.fn is None:
            return (), (), (), (), (), (), [], None

        bindings = self.resolve_callable_bindings(
            provider.fn,
            signature=provider.signature,
            hints=provider._cached_hints,
        )
        dep_params: list[tuple[str, DependencyKey]] = []
        seed_params: list[tuple[str, DependencyKey]] = []
        seed_specs: list[tuple[str, DependencyKey, int, Any]] = []
        request_params: list[ParamDeclaration] = []
        default_params: list[tuple[str, Any]] = []
        graph_deps: list[DependencyKey] = []
        context_param: str | None = None

        for binding in bindings:
            if binding.is_variadic:
                msg = f"Provider {_format_key(key)} cannot declare variadic parameter {binding.name!r}"
                raise DIRegistrationError(msg)

            if binding.is_bound_partial:
                continue

            if binding.marker is None and _is_di_context_annotation(binding.annotation):
                if context_param is not None:
                    msg = f"Provider {_format_key(key)} declares more than one DIContext parameter"
                    raise DIRegistrationError(msg)
                context_param = binding.name
                continue

            if binding.marker is not None:
                if binding.is_positional_only:
                    msg = (
                        f"Parameter {binding.name!r} of provider {_format_key(key)} is marked as a dependency "
                        "but is positional-only."
                    )
                    raise DIRegistrationError(msg)
                dep_key = binding.dependency_key
                if dep_key is None:
                    if binding.has_default:
                        if binding.default_factory is None:
                            default_params.append((binding.name, binding.default))
                        continue
                    msg = (
                        f"Provider {_format_key(key)} parameter {binding.name!r} "
                        "declares a TypeDependency marker without a concrete type annotation"
                    )
                    raise DIRegistrationError(msg)

                target_provider = self._providers.get(dep_key)
                if target_provider is None:
                    if binding.has_default:
                        if binding.default_factory is None:
                            default_params.append((binding.name, binding.default))
                        continue
                    graph_deps.append(dep_key)
                    continue

                if target_provider.is_seed:
                    seed_params.append((binding.name, dep_key))
                    seed_specs.append(self._build_seed_spec(binding, dep_key))
                else:
                    dep_params.append((binding.name, dep_key))
                graph_deps.append(dep_key)
                continue

            seed_key = _match_seed_key(binding.annotation, self._providers)
            if seed_key is not None:
                seed_params.append((binding.name, seed_key))
                seed_specs.append(self._build_seed_spec(binding, seed_key))
                graph_deps.append(seed_key)
                continue

            param_decl = _extract_param_declaration(
                binding.name,
                binding.raw_annotation,
                has_default=binding.has_default,
                default=binding.default,
                default_factory=binding.default_factory,
                require_explicit_marker=True,
            )
            if param_decl is not None:
                if request_scope_index is not None and scope_index < request_scope_index:
                    req_stub = Provider.seed(f"{param_decl.location}:{param_decl.wire_name}", scope="request")
                    raise CaptiveDependencyError(
                        key,
                        provider=provider,
                        dependency_key=req_stub.key,
                        dependency_provider=req_stub,
                        scopes=self.scopes,
                        registry_name=self.name,
                    )
                request_params.append(param_decl)
                continue

            msg = (
                f"Parameter {binding.name!r} of provider {_describe_provider(provider)} is not marked as a dependency. "
                f"Mark it as '{binding.name}: NamedDependency[...]', '{binding.name}: TypeDependency[...]', "
                f"or '{binding.name}: FromQuery[...]'"
            )
            raise DIRegistrationError(msg)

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
    def _dependency_path(target: Any, edges: Mapping[Any, list[Any]], order: tuple[Any, ...]) -> tuple[Any, ...]:
        depth: dict[Any, int] = {}
        came_from: dict[Any, Any] = {}
        for key in reversed(order):
            below = depth.setdefault(key, 0) + 1
            for dependency_key in edges.get(key, ()):
                if depth.get(dependency_key, below) >= below:
                    depth[dependency_key] = below
                    came_from[dependency_key] = key
        path = [target]
        while path[-1] in came_from:
            path.append(came_from[path[-1]])
        return tuple(reversed(path))

    @staticmethod
    def _validate_scopes(scopes: Iterable[str], registry_name: str) -> tuple[str, ...]:
        if isinstance(scopes, (str, bytes, bytearray)):
            msg = "scopes must be an iterable of scope names, not a string"
            raise DIRegistrationError(msg)
        scope_tuple = tuple(scopes)
        if not scope_tuple:
            msg = f"Registry {registry_name!r} was given an empty scope order."
            raise DIRegistrationError(msg)
        seen: set[str] = set()
        for scope_name in scope_tuple:
            raw_name: Any = scope_name
            if not isinstance(raw_name, str) or not raw_name:
                msg = f"Each scope name must be a non-empty string, got {raw_name!r}"
                raise DIRegistrationError(msg)
            if scope_name in seen:
                msg = (
                    f"Registry {registry_name!r} has duplicate scopes in {_format_scope_chain(scope_tuple)}. "
                    "Scope names must be unique."
                )
                raise DIRegistrationError(msg)
            seen.add(scope_name)
        return scope_tuple

    @staticmethod
    def _dedupe_plugins(existing: Sequence[Any], added: Sequence[Any]) -> tuple[Any, ...]:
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
    def _build_seed_spec(binding: DependencyBinding, seed_key: DependencyKey) -> tuple[str, DependencyKey, int, Any]:
        allows_none = unwrap_optional_type(binding.annotation) is not binding.annotation
        if binding.has_default and binding.default_factory is not None:
            return (binding.name, seed_key, 2, None)
        if binding.has_default:
            return (binding.name, seed_key, 1, binding.default)
        if allows_none:
            return (binding.name, seed_key, 1, None)
        return (binding.name, seed_key, 0, None)


def check_divergence(
    registries: Iterable[DIRegistry],
    *,
    scopes: Collection[str] | None = None,
    ignore: Iterable[DependencyKey | Provider] | None = None,
    raise_on_divergence: bool = False,
) -> None:
    """Check for predecessor divergences of providers shared across ``registries``."""
    if scopes is not None and isinstance(scopes, (str, bytes, bytearray)):
        msg = "scopes must be a collection of scope names, not a string"
        raise DIRegistrationError(msg)
    ignore_set = set(ignore) if ignore is not None else set()
    seen: dict[Provider, dict[_Predecessors, str]] = {}

    for registry in registries:
        registry.freeze()
        checked = scopes if scopes is not None else (registry.scopes[0],)
        for key in registry._topological_order:
            provider = registry._providers[key]
            if provider.scope not in checked:
                continue
            predecessors = registry._predecessors[provider]
            recorded = seen.setdefault(provider, {})
            if predecessors in recorded:
                continue
            if not recorded:
                recorded[predecessors] = registry.name
                continue
            first, first_name = next(iter(recorded.items()))
            recorded[predecessors] = registry.name
            finding = ValueGraphDivergence(
                key=key,
                provider=provider,
                first_registry=first_name,
                registry=registry.name,
                bindings=_divergent_bindings(first, predecessors),
            )
            if provider in ignore_set or key in ignore_set:
                continue
            if raise_on_divergence:
                raise DivergenceError(finding)
            warnings.warn(str(finding), DivergenceWarning, stacklevel=2)


def coerce_dependencies(
    dependencies: Mapping[Any, Provider | Callable[..., Any]] | Iterable[Provider] | None,
) -> dict[DependencyKey, Provider]:
    """Normalize a mapping or iterable of dependency declarations into a key-to-Provider dict."""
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
                resolved = Provider(value, key=validated_key)
            else:
                msg = (
                    f"Provider for key {format_dependency_key(validated_key)} "
                    f"must be a Provider or callable, got {value!r}"
                )
                raise DIRegistrationError(msg)
            result[resolved.key] = resolved
        return result

    if isinstance(raw_dependencies, Iterable) and not isinstance(raw_dependencies, (str, bytes, bytearray)):
        for item in raw_dependencies:
            if not isinstance(item, Provider):
                msg = f"Iterable dependency entries must be Provider instances, got {item!r}"
                raise DIRegistrationError(msg)
            result[item.key] = item
        return result

    msg = f"Dependencies must be a mapping or iterable of Provider instances, got {type(raw_dependencies).__name__}"
    raise DIRegistrationError(msg)


def _validate_dependency_key(key: Any) -> DependencyKey:
    if isinstance(key, type):
        return key
    if isinstance(key, str) and key:
        return key
    msg = f"Dependency key must be a non-empty str or type, got {key!r}"
    raise DIRegistrationError(msg)


def _rekey_provider(
    key: DependencyKey,
    provider: Provider,
    *,
    scope: str | None = None,
) -> Provider:
    target_scope = scope if scope is not None else provider.scope
    if provider._explicit_key == key and provider.scope == target_scope:
        return provider
    if provider.is_seed:
        return Provider.seed(key, scope=target_scope)
    if provider._explicit_key is not None and provider.key == key and provider.scope == target_scope:
        return provider
    target_kind = ProviderKind.TYPE if isinstance(key, type) else ProviderKind.NAMED
    return Provider(
        provider.fn,
        kind=target_kind,
        scope=target_scope,
        key=key,
        sync_to_thread=provider._raw_sync_to_thread,
        signature=provider.signature,
        return_type=provider.return_type,
    )


def _match_seed_key(annotation: Any, providers: Mapping[DependencyKey, Provider]) -> DependencyKey | None:
    candidate = unwrap_optional_type(annotation)
    if isinstance(candidate, type):
        provider = providers.get(candidate)
        if provider is not None and provider.is_seed:
            return candidate
    return None


def _divergent_bindings(
    first: _Predecessors, this: _Predecessors
) -> dict[DependencyKey, tuple[Provider | None, Provider | None]]:
    left = {p.key: p for p in first}
    right = {p.key: p for p in this}
    return {
        key: (left.get(key), right.get(key))
        for key in left.keys() | right.keys()
        if left.get(key) is not right.get(key)
    }
