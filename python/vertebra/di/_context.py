"""Runtime DI context with Litestar 3.0 parity, predecessor-keyed caching, and LIFO teardown."""

import asyncio
import atexit
import concurrent.futures
import contextlib
import contextvars
import functools
import inspect
import logging
import queue
import sys
import threading
import weakref
from collections import deque
from collections.abc import AsyncGenerator, Awaitable, Callable, Collection, Coroutine, Generator, Mapping, Sequence
from types import MappingProxyType, TracebackType
from typing import TYPE_CHECKING, Any, ClassVar, Final, NoReturn, Self, cast, overload

import msgspec

from vertebra.di._helpers import describe_callable, describe_provider, format_key, format_scope_chain, suggest_key
from vertebra.di.core import (
    DependencyKey,
    DIContextClosedError,
    DIException,
    DIRegistrationError,
    DIResolutionError,
    DIScopeError,
    InjectionTarget,
    MissingProviderError,
    MissingSeedError,
    Provider,
    ScopeMismatchError,
    extract_param_declaration,
    format_dependency_key,
)
from vertebra.di.registry import REGISTRY_SEQUENCE, DIRegistry, ProviderPlan, check_divergence
from vertebra.typing import Empty

if TYPE_CHECKING:
    from typing_extensions import TypeForm

    from vertebra.framework.params import ParamKey

__all__ = ("DIContext", "PreparedDIContext")

_logger = logging.getLogger(__name__)
_IS_PY_313_PLUS: Final[bool] = sys.version_info >= (3, 13)

type _CacheKey = tuple[Provider, frozenset[Provider]]
type _TeardownCallback = Callable[["DIContext", BaseException | None], Any]

_CTX_RUNNING_PROVIDER_SLOT: contextvars.ContextVar[Provider | None] = contextvars.ContextVar(
    "vertebra_di_producing", default=None
)

_MISSING: Final[object] = object()
_SINGLE_REQUEST_SCOPES: Final[frozenset[str]] = frozenset({"request", "handler"})
_EMPTY_FROZEN_SEEDS: Final[frozenset[DependencyKey]] = frozenset()
_CELL_UNSET: Final[int] = 0
_CELL_RESOLVING: Final[int] = 1
_CELL_READY: Final[int] = 2
_EMPTY_SEEDS_MAP: Final[dict[DependencyKey, Any]] = {}
_EMPTY_SEEDS_VIEW: Final[MappingProxyType[DependencyKey, Any]] = MappingProxyType(_EMPTY_SEEDS_MAP)
_EMPTY_PARAMS: Final[Mapping[Any, Any]] = MappingProxyType({})
_LOCK_INIT_GUARDS: Final[tuple[threading.Lock, ...]] = tuple(threading.Lock() for _ in range(64))
_CHILD_SHARD_COUNT: Final[int] = 64
_CHILD_SHARD_MASK: Final[int] = _CHILD_SHARD_COUNT - 1


class PreparedDIContext:
    """Pre-validated factory spawning ``DIContext`` instances with zero repeated scope checks."""

    __slots__ = ("_default_parent", "_default_parent_registry", "_scope_index", "registry", "scope")

    registry: DIRegistry
    scope: str

    def __init__(
        self,
        registry: DIRegistry,
        scope: str | None = None,
        parent: "DIContext | PreparedDIContext | None" = None,
    ) -> None:
        """Freeze ``registry`` and validate scope ordering and creation time against ``parent``."""
        registry.freeze()
        scopes = registry.scopes
        if parent is not None and scopes != parent.registry.scopes:
            msg = (
                f"Cannot nest a context resolving through registry {registry.name!r} inside {parent!r}: "
                f"{registry.name!r} declares scopes {format_scope_chain(scopes)}, but "
                f"{parent.registry.name!r} declares {format_scope_chain(parent.registry.scopes)}."
            )
            raise DIScopeError(msg)
        resolved_scope = _infer_scope(registry, scope, parent)
        scope_index = registry._scope_indices.get(resolved_scope)
        if scope_index is None:
            msg = (
                f"Registry {registry.name!r} has no scope {resolved_scope!r}. "
                f"Known scopes: {format_scope_chain(scopes)}"
            )
            raise DIScopeError(msg)
        if parent is None:
            if resolved_scope != scopes[0]:
                msg = (
                    f"A context without a parent has to use the outermost scope {scopes[0]!r}. "
                    f"Got {resolved_scope!r}. Scope order: {format_scope_chain(scopes)}"
                )
                raise DIScopeError(msg)
        else:
            if isinstance(parent, DIContext):
                if parent._closed:
                    msg = f"Cannot open DIContext for scope {resolved_scope!r} with closed parent {parent!r}"
                    raise DIContextClosedError(msg)
                if registry is not parent._registry:
                    parent._raise_if_registry_created_after_context_entered(registry)
            parent_index = registry._scope_indices[parent.scope]
            if scope_index != parent_index + 1:
                msg = (
                    f"Cannot enter scope {resolved_scope!r} out of order. {resolved_scope!r} does not directly follow "
                    f"{parent.scope!r}. scope order: {format_scope_chain(scopes)}"
                )
                raise DIScopeError(msg)
        self.registry = registry
        self.scope = resolved_scope
        self._scope_index: int = scope_index
        self._default_parent: DIContext | None = parent if isinstance(parent, DIContext) else None
        self._default_parent_registry: DIRegistry | None = (
            self._default_parent._registry if self._default_parent is not None else None
        )

    @property
    def scope_index(self) -> int:
        """Zero-based pre-validated index of ``scope`` in the registry chain."""
        return self._scope_index

    def __repr__(self) -> str:
        """Return a diagnostic representation of this prepared context."""
        return f"<{type(self).__name__} scope={self.scope!r} registry={self.registry.name!r}>"

    def create(
        self,
        parent: "DIContext | None" = None,
        seeds: Mapping[DependencyKey, Any] | None = None,
        *,
        request_params: "Mapping[ParamKey, Any] | None" = None,
        allow_lazy_seeds: bool = False,
    ) -> "DIContext":
        """Instantiate a fresh ``DIContext`` bound to this factory's registry and scope."""
        effective_parent = parent if parent is not None else self._default_parent
        return DIContext(
            self.registry,
            self.scope,
            effective_parent,
            seeds,
            self,
            request_params=request_params,
            allow_lazy_seeds=allow_lazy_seeds,
        )


class DIContext:
    """Resolve compiled providers and unwind callbacks before generator teardowns."""

    __vertebra_di_context__: ClassVar[bool] = True

    __slots__ = (
        "_attachments",
        "_cells",
        "_child_shards",
        "_children",
        "_closed",
        "_declared_seeds",
        "_entered",
        "_entered_at",
        "_is_single_request",
        "_lock",
        "_parent",
        "_registry",
        "_request_params",
        "_response_status",
        "_scope",
        "_scope_index",
        "_seeds",
        "_seeds_view",
        "_teardown",
        "_teardown_callbacks",
        "_values",
    )

    _registry: DIRegistry
    _scope: str
    _scope_index: int
    _parent: "DIContext | None"
    _declared_seeds: frozenset[DependencyKey]
    _is_single_request: bool
    _seeds: dict[DependencyKey, Any]
    _seeds_view: MappingProxyType[DependencyKey, Any] | None
    _request_params: "Mapping[ParamKey, Any]"
    _lock: "threading.Lock | None"
    _cells: "dict[_CacheKey, _ProviderCell] | None"
    _values: dict[_CacheKey, Any] | None
    _teardown: "list[_TeardownEntry] | None"
    _attachments: dict[Any, Any] | None
    _response_status: int | None
    _teardown_callbacks: list[tuple[_TeardownCallback, bool]] | None
    _children: "set[DIContext] | None"
    _child_shards: "tuple[tuple[threading.Lock, set[DIContext]], ...] | None"
    _entered: bool
    _entered_at: int
    _closed: bool

    def __init__(
        self,
        registry: DIRegistry,
        scope: str | None = None,
        parent: "DIContext | None" = None,
        seeds: Mapping[DependencyKey, Any] | None = None,
        prepared: PreparedDIContext | None = None,
        *,
        request_params: "Mapping[ParamKey, Any] | None" = None,
        scope_index: int | None = None,
        allow_lazy_seeds: bool = False,
    ) -> None:
        """Initialize a scoped runtime context, validating against ``prepared`` when supplied."""
        if prepared is None:
            registry.freeze()
            resolved_registry = registry
            scopes = resolved_registry.scopes
            if parent is not None and scopes != parent._registry.scopes:
                msg = (
                    f"Cannot nest a context resolving through registry {resolved_registry.name!r} inside {parent!r}: "
                    f"{resolved_registry.name!r} declares scopes {format_scope_chain(scopes)}, but "
                    f"{parent._registry.name!r} declares {format_scope_chain(parent._registry.scopes)}."
                )
                raise DIScopeError(msg)
            resolved_scope = _infer_scope(resolved_registry, scope, parent)
            validated_index = resolved_registry._scope_indices.get(resolved_scope)
            if validated_index is None:
                msg = (
                    f"Registry {resolved_registry.name!r} has no scope {resolved_scope!r}. "
                    f"Known scopes: {format_scope_chain(scopes)}"
                )
                raise DIScopeError(msg)
            if parent is None:
                if resolved_scope != scopes[0]:
                    msg = (
                        f"A context without a parent has to use the outermost scope {scopes[0]!r}. "
                        f"Got {resolved_scope!r}. Scope order: {format_scope_chain(scopes)}"
                    )
                    raise DIScopeError(msg)
            else:
                if parent._closed:
                    msg = f"Cannot open DIContext for scope {resolved_scope!r} with closed parent {parent!r}"
                    raise DIContextClosedError(msg)
                if resolved_registry is not parent._registry:
                    parent._raise_if_registry_created_after_context_entered(resolved_registry)
                if validated_index != parent._scope_index + 1:
                    msg = (
                        f"Cannot enter scope {resolved_scope!r} out of order. {resolved_scope!r} does not directly "
                        f"follow {parent.scope!r}. scope order: {format_scope_chain(scopes)}"
                    )
                    raise DIScopeError(msg)
            resolved_index = validated_index if scope_index is None else scope_index
        else:
            resolved_registry = prepared.registry
            resolved_scope = prepared.scope
            resolved_index = prepared._scope_index if scope_index is None else scope_index
            if (
                parent is not prepared._default_parent
                or (parent is not None and parent._registry is not prepared._default_parent_registry)
                or (parent is None and resolved_index != 0)
            ):
                scopes = resolved_registry.scopes
                if parent is None:
                    if resolved_index != 0:
                        msg = (
                            f"A context without a parent has to use the outermost scope {scopes[0]!r}. "
                            f"Got {resolved_scope!r}. Scope order: {format_scope_chain(scopes)}"
                        )
                        raise DIScopeError(msg)
                else:
                    if scopes != parent._registry.scopes:
                        msg = (
                            f"Cannot nest a context resolving through registry {resolved_registry.name!r} "
                            f"inside {parent!r}: {resolved_registry.name!r} declares scopes "
                            f"{format_scope_chain(scopes)}, but {parent._registry.name!r} declares "
                            f"{format_scope_chain(parent._registry.scopes)}."
                        )
                        raise DIScopeError(msg)
                    if resolved_index != parent._scope_index + 1:
                        msg = (
                            f"Cannot enter scope {resolved_scope!r} out of order. {resolved_scope!r} does not "
                            f"directly follow {parent._scope!r}. scope order: {format_scope_chain(scopes)}"
                        )
                        raise DIScopeError(msg)
                    if resolved_registry is not parent._registry:
                        parent._raise_if_registry_created_after_context_entered(resolved_registry)

        if parent is not None:
            if parent._closed:
                msg = f"Cannot create child scope {resolved_scope!r} from closed parent scope {parent._scope!r}"
                raise DIContextClosedError(msg)
            if not allow_lazy_seeds:
                ancestor: DIContext | None = parent
                while ancestor is not None:
                    ancestor_missing = ancestor._compute_missing_seeds()
                    if ancestor_missing:
                        first_key = next(iter(ancestor_missing))
                        raise ancestor._missing_seed_error(first_key)
                    ancestor = ancestor._parent

        seed_dict: dict[DependencyKey, Any] = dict(seeds) if seeds else _EMPTY_SEEDS_MAP
        declared = resolved_registry._seeds_by_scope.get(resolved_scope, {})
        if seed_dict or declared:
            self._validate_initial_seeds(seed_dict, declared, resolved_registry, resolved_scope, allow_lazy_seeds)

        self._initialize(
            resolved_registry,
            resolved_scope,
            resolved_index,
            parent,
            seed_dict,
            request_params,
        )

    @property
    def scope(self) -> str:
        """Scope name owned by this context."""
        return self._scope

    @property
    def scope_index(self) -> int:
        """Zero-based index of this context's scope in the registry scope chain."""
        return self._scope_index

    @property
    def registry(self) -> DIRegistry:
        """Frozen ``DIRegistry`` bound to this context."""
        return self._registry

    @property
    def parent(self) -> "DIContext | None":
        """Enclosing parent context, or ``None`` for root scopes."""
        return self._parent

    @property
    def seeds(self) -> MappingProxyType[DependencyKey, Any]:
        """Read-only view of seed values supplied directly to this context."""
        if self._seeds_view is None:
            self._seeds_view = MappingProxyType(self._seeds)
        return self._seeds_view

    @property
    def closed(self) -> bool:
        """Whether this context has been closed and unwound."""
        return self._closed

    @property
    def response_status(self) -> int | None:
        """HTTP status recorded for this scope, if available."""
        return self._response_status

    @response_status.setter
    def response_status(self, value: int | None) -> None:
        self._response_status = value

    @property
    def missing_seeds(self) -> frozenset[DependencyKey]:
        """Declared seed keys for this scope not yet supplied."""
        return self._compute_missing_seeds()

    def __repr__(self) -> str:
        """Return a diagnostic representation matching Litestar 3.0 state labels."""
        state = "closed" if self._closed else "open" if self._entered else "not entered"
        return (
            f"<{type(self).__name__} [{state}] scope={self._scope!r} registry={self._registry.name!r} at {id(self):#x}>"
        )

    def get_attachment(self, key: Any, default: Any = None) -> Any:
        """Return the value attached to this scope or the supplied default."""
        attachments = self._attachments
        return default if attachments is None else attachments.get(key, default)

    def set_attachment(self, key: Any, value: Any) -> None:
        """Store a value for this scope's lifetime."""
        attachments = self._attachments
        if attachments is None:
            with _LOCK_INIT_GUARDS[(id(self) >> 4) & 63]:
                attachments = self._attachments
                if attachments is None:
                    attachments = self._attachments = {}
        attachments[key] = value

    def pop_attachment(self, key: Any, default: Any = None) -> Any:
        """Remove and return an attachment from this scope or return the default."""
        attachments = self._attachments
        return default if attachments is None else attachments.pop(key, default)

    def add_teardown(self, callback: _TeardownCallback, *, is_async: bool = False) -> None:
        """Run a callback with this scope and body exception when the scope closes."""
        with self._ensure_lock():
            self._raise_if_closed()
            if self._teardown_callbacks is None:
                self._teardown_callbacks = []
            self._teardown_callbacks.append((callback, is_async))

    def seed(self, seeds: Mapping[DependencyKey, Any]) -> None:
        """Atomically supply lazy seed values declared for this context's scope."""
        with self._ensure_lock():
            self._raise_if_closed()
            declared = self._registry._seeds_by_scope.get(self._scope, {})
            for key in seeds:
                if key not in declared:
                    raise self._seed_error(seeds, declared, self._registry, self._scope)
            overlap = [key for key in seeds if key in self._seeds]
            if overlap:
                seeded = ", ".join(format_key(key) for key in overlap)
                msg = f"Cannot seed {self!r}: it has a value for {seeded}"
                raise DIRegistrationError(msg)
            if not seeds:
                return
            if self._seeds is _EMPTY_SEEDS_MAP:
                self._seeds = dict(seeds)
                self._seeds_view = None
            else:
                self._seeds.update(seeds)

    def update_request_params(self, params: "Mapping[ParamKey, Any]") -> None:
        """Merge additional validated request parameters into this context."""
        if not params:
            return
        with self._ensure_lock():
            self._raise_if_closed()
            if not self._request_params:
                self._request_params = dict(params)
            elif isinstance(self._request_params, dict):
                self._request_params.update(params)
            else:
                merged = dict(self._request_params)
                merged.update(params)
                self._request_params = merged

    def enter_nested(
        self,
        registry: DIRegistry | None = None,
        scope: str | None = None,
        seeds: Mapping[DependencyKey, Any] | None = None,
        *,
        request_params: "Mapping[ParamKey, Any] | None" = None,
        allow_lazy_seeds: bool = False,
    ) -> "DIContext":
        """Return a new child ``DIContext`` nested under this context."""
        target_registry = self._registry if registry is None else registry
        return DIContext(
            target_registry,
            scope=scope,
            parent=self,
            seeds=seeds,
            request_params=request_params,
            allow_lazy_seeds=allow_lazy_seeds,
        )

    @staticmethod
    def solve_sync_fast(
        registry: DIRegistry,
        scope_index: int,
        key: DependencyKey,
        *,
        parent: "DIContext | None" = None,
        seeds: Mapping[DependencyKey, Any] | None = None,
        request_params: "Mapping[ParamKey, Any] | None" = None,
        local_cache: dict[DependencyKey, Any] | None = None,
    ) -> Any:
        """Resolve a pure-sync, generator-free dependency subgraph without allocating a ``DIContext``."""
        plan = registry.get_plan(key)
        if plan.scope_index > scope_index:
            raise ScopeMismatchError(
                key,
                provider=plan.provider,
                context_scope=registry.scopes[scope_index],
                entered_scopes=registry.scopes[: scope_index + 1],
                scopes=registry.scopes,
                registry_name=registry.name,
            )

        if plan.scope_index < scope_index:
            if parent is None:
                raise ScopeMismatchError(
                    key,
                    provider=plan.provider,
                    context_scope=registry.scopes[scope_index],
                    entered_scopes=(registry.scopes[scope_index],),
                    scopes=registry.scopes,
                    registry_name=registry.name,
                )
            return parent.solve_sync(key)

        provider = plan.provider
        if provider.is_seed:
            if seeds is not None and key in seeds:
                return seeds[key]
            raise MissingSeedError(
                key,
                provider=provider,
                seeded=seeds.keys() if seeds is not None else (),
                owner=None,
                registry_name=registry.name,
            )

        if plan.is_subgraph_async:
            msg = f"Cannot resolve async dependency {format_dependency_key(key)} synchronously"
            raise DIScopeError(msg)
        if plan.is_subgraph_context_aware:
            msg = f"Cannot resolve DIContext-aware dependency {format_dependency_key(key)} via solve_sync_fast"
            raise DIScopeError(msg)
        if provider.is_generator or provider.is_async_generator:
            msg = f"Cannot resolve generator dependency {format_dependency_key(key)} via solve_sync_fast"
            raise DIScopeError(msg)

        if local_cache is not None and key in local_cache:
            return local_cache[key]

        dep = provider.fn
        if dep is None:
            msg = f"Provider {format_dependency_key(key)} has no callable fn"
            raise DIException(msg)

        if not plan.has_params:
            result = dep()
        else:
            cache = local_cache if local_cache is not None else ({} if plan.dep_params else None)
            kwargs: dict[str, Any] = dict(plan.default_params)
            for param_name, seed_key, mode, fallback in plan.seed_specs:
                include_seed, resolved_seed = _resolve_seed_fast(
                    registry,
                    scope_index,
                    seed_key,
                    mode,
                    fallback,
                    parent,
                    seeds,
                )
                if include_seed:
                    kwargs[param_name] = resolved_seed
            for param_name, dep_key in plan.dep_params:
                kwargs[param_name] = DIContext.solve_sync_fast(
                    registry,
                    scope_index,
                    dep_key,
                    parent=parent,
                    seeds=seeds,
                    request_params=request_params,
                    local_cache=cache,
                )
            for decl in plan.request_params:
                param_key = decl.param_key
                if request_params is not None and param_key in request_params:
                    kwargs[decl.param_name] = request_params[param_key]
                else:
                    found = parent._lookup_request_param(param_key) if parent is not None else _MISSING
                    if found is not _MISSING:
                        kwargs[decl.param_name] = found
                    elif decl.has_default:
                        if decl.default_factory is None:
                            kwargs[decl.param_name] = decl.default
                    else:
                        msg = (
                            f"Missing request parameter {param_key!r} for provider "
                            f"{format_dependency_key(key)} parameter {decl.param_name!r}"
                        )
                        raise DIScopeError(msg)
            result = dep(**kwargs)

        if local_cache is not None:
            local_cache[key] = result
        return result

    def has_seed(self, key: DependencyKey) -> bool:
        """Return True if ``key`` was supplied as a seed in this context or any enclosing parent."""
        ctx: DIContext | None = self
        while ctx is not None:
            if key in ctx._seeds:
                return True
            ctx = ctx._parent
        return False

    def has_solved(self, key: DependencyKey) -> bool:
        """Return True if ``key`` is already seeded or solved on this context."""
        provider = self._registry._providers.get(key)
        if provider is None:
            return False
        if provider.is_seed:
            return provider.scope == self._scope and key in self._seeds
        cache_key: _CacheKey = (provider, self._registry._predecessors[provider])
        values = self._values
        if values is not None:
            cached = values.get(cache_key, _MISSING)
            if cached is not _MISSING and not isinstance(cached, _InFlightFuture):
                return True
        cells = self._cells
        cell = cells.get(cache_key) if cells is not None else None
        return cell is not None and cell._state == _CELL_READY

    @overload
    def get(self, key: str) -> Any: ...

    @overload
    def get[T](self, key: "TypeForm[T]") -> T: ...

    def get(self, key: Any) -> Any:
        """Return the previously solved or seeded value of ``key`` without invoking providers."""
        self._check_usable(allow_running_inside_provider=True)
        provider = self._registry._providers.get(key)
        if provider is not None:
            owner = self._get_context_for_scope(provider.scope)
            if owner is not None:
                if provider.is_seed:
                    seed_value = owner._seeds.get(key, _MISSING)
                    if seed_value is not _MISSING:
                        owner._raise_if_closed()
                        return seed_value
                else:
                    cache_key: _CacheKey = (provider, self._registry._predecessors[provider])
                    values = owner._values
                    if values is not None:
                        cached = values.get(cache_key, _MISSING)
                        if cached is not _MISSING and not isinstance(cached, _InFlightFuture):
                            owner._raise_if_closed()
                            return cached
                    cells = owner._cells
                    cell = cells.get(cache_key) if cells is not None else None
                    if cell is not None and cell._state == _CELL_READY:
                        owner._raise_if_closed()
                        return cell._value

        msg = (
            f"Cannot statically get {format_key(key)}. It has not been resolved in "
            f"{self!r} or any of its parents. entered scopes: {format_scope_chain(self._entered_scopes)}"
        )
        raise DIResolutionError(msg)

    def rebind_registry(self, registry: DIRegistry) -> None:
        """Rebind this context to a compatible frozen registry while preserving cache and teardowns."""
        with self._ensure_lock():
            self._raise_if_closed()
            if not registry.is_frozen:
                msg = "DIRegistry must be frozen before rebinding a DIContext"
                raise DIRegistrationError(msg)
            check_divergence((registry, self._registry), scopes=(self._scope,), raise_on_divergence=True)
            new_scope_index = registry.validate_scope(
                self._scope,
                parent_scope=self._parent._scope if self._parent is not None else None,
            )
            self._registry = registry
            self._scope_index = new_scope_index
            self._declared_seeds = registry.scope_seeds(new_scope_index)
            if self._entered and registry._created_at > self._entered_at:
                self._entered_at = registry._created_at

    def solve_sync(self, key: DependencyKey) -> Any:
        """Resolve ``key`` synchronously within this context or its owning enclosing scope."""
        self._check_usable(for_method="solve_sync")
        registry = self._registry
        plan = registry.get_plan(key)
        return self._resolve_plan_sync(plan, registry)

    @overload
    async def solve(self, key: str) -> Any: ...

    @overload
    async def solve[T](self, key: "TypeForm[T]") -> T: ...

    async def solve(self, key: Any) -> Any:
        """Resolve ``key`` asynchronously within this context or its owning enclosing scope."""
        self._check_usable(for_method="solve")
        registry = self._registry
        plan = registry.get_plan(key)
        return await self._resolve_plan_async(plan, registry)

    @overload
    async def solve_many(self, key1: str, /, *keys: DependencyKey) -> tuple[Any, ...]: ...

    @overload
    async def solve_many(self, key1: DependencyKey, key2: str, /, *keys: DependencyKey) -> tuple[Any, ...]: ...

    @overload
    async def solve_many(
        self, key1: DependencyKey, key2: DependencyKey, key3: str, /, *keys: DependencyKey
    ) -> tuple[Any, ...]: ...

    @overload
    async def solve_many[T1](self, key1: "TypeForm[T1]", /) -> tuple[T1]: ...

    @overload
    async def solve_many[T1, T2](self, key1: "TypeForm[T1]", key2: "TypeForm[T2]", /) -> tuple[T1, T2]: ...

    @overload
    async def solve_many[T1, T2, T3](
        self, key1: "TypeForm[T1]", key2: "TypeForm[T2]", key3: "TypeForm[T3]", /
    ) -> tuple[T1, T2, T3]: ...

    @overload
    async def solve_many(self, *keys: DependencyKey) -> tuple[Any, ...]: ...

    async def solve_many(self, *keys: Any) -> tuple[Any, ...]:
        """Resolve zero or more dependency keys asynchronously in argument order."""
        self._check_usable(for_method="solve_many")
        if not keys:
            return ()
        registry = self._registry
        if len(keys) == 1:
            return (await self._resolve_plan_async(registry.get_plan(keys[0]), registry),)
        if len(keys) == 2:
            return (
                await self._resolve_plan_async(registry.get_plan(keys[0]), registry),
                await self._resolve_plan_async(registry.get_plan(keys[1]), registry),
            )
        results: list[Any] = [None] * len(keys)
        for idx, key in enumerate(keys):
            results[idx] = await self._resolve_plan_async(registry.get_plan(key), registry)
        return tuple(results)

    async def solve_arguments(
        self,
        fn: Callable[..., Any],
        *,
        supplied: Collection[str] = (),
    ) -> dict[str, Any]:
        """Return resolved dependency keyword arguments for ``fn``, omitting ``supplied`` names."""
        self._check_usable(for_method="solve_arguments")
        target = InjectionTarget._for_callable(fn)
        supplied_set = frozenset(supplied)
        if not target._takes_any_keyword and not target._parameter_names.issuperset(supplied_set):
            undeclared = ", ".join(repr(name) for name in sorted(supplied_set - target._parameter_names))
            msg = (
                f"Cannot solve the arguments of {describe_callable(target.fn)}: 'supplied' names "
                f"parameters it does not declare: {undeclared}"
            )
            raise DIResolutionError(msg)

        registry = self._registry
        resolved: dict[str, Any] = {}
        for dependency in target.dependencies:
            if dependency.parameter_name in supplied_set:
                continue
            provider = registry._providers.get(dependency.key)
            if provider is None:
                if dependency.optional:
                    continue
                raise MissingProviderError(
                    dependency.key,
                    registry_name=registry.name,
                    known_keys=registry._providers,
                    required_by=target,
                )
            if provider.is_seed and not self.has_seed(dependency.key) and dependency.optional:
                continue
            resolved[dependency.parameter_name] = await self._resolve_plan_async(
                registry.get_plan(dependency.key), registry
            )

        if target.request_parameters:
            cached_req_bindings = _get_cached_req_param_bindings(registry, target.fn)
            for req_param in target.request_parameters:
                if req_param.name in supplied_set or req_param.name in resolved:
                    continue
                entry = cached_req_bindings.get(req_param.name)
                if entry is None:
                    continue
                binding, decl = entry
                if decl is None:
                    continue
                found = self._lookup_request_param(decl.param_key)
                if found is not _MISSING:
                    resolved[binding.name] = found
                elif decl.has_default:
                    if decl.default_factory is None:
                        resolved[binding.name] = decl.default
                elif not req_param.required:
                    resolved[binding.name] = None
                else:
                    msg = (
                        f"Missing request parameter {decl.param_key!r} for callable "
                        f"{describe_callable(target.fn)} parameter {binding.name!r}"
                    )
                    raise DIScopeError(msg)

        if target._context_parameters:
            for param_name in target._context_parameters:
                if param_name not in supplied_set and param_name not in resolved:
                    resolved[param_name] = self

        return resolved

    @overload
    async def inject[T](
        self,
        fn: Callable[..., Awaitable[T]],
        args: tuple[Any, ...] = (),
        kwargs: Mapping[str, Any] | None = None,
        *,
        sync_to_thread: bool | None = None,
    ) -> T: ...

    @overload
    async def inject[T](
        self,
        fn: Callable[..., T],
        args: tuple[Any, ...] = (),
        kwargs: Mapping[str, Any] | None = None,
        *,
        sync_to_thread: bool | None = None,
    ) -> T: ...

    async def inject(
        self,
        fn: Callable[..., Any],
        args: tuple[Any, ...] = (),
        kwargs: Mapping[str, Any] | None = None,
        *,
        sync_to_thread: bool | None = None,
    ) -> Any:
        """Resolve dependencies for ``fn`` and invoke it with ``args`` and ``kwargs``."""
        self._check_usable(for_method="inject")
        target = InjectionTarget._for_callable(fn)
        call_kwargs = dict(kwargs) if kwargs else {}
        supplied = call_kwargs.keys() | set(target._positional_names[: len(args)])
        resolved = await self.solve_arguments(target, supplied=supplied)
        resolved.update(call_kwargs)
        return await target._call(args, resolved, sync_to_thread=sync_to_thread)

    def reopen(self) -> None:
        """Reopen a closed root context so it can serve another lifecycle."""
        with self._ensure_lock():
            if not self._closed:
                if not self._entered:
                    self._entered = True
                    self._entered_at = next(REGISTRY_SEQUENCE)
                return
            self._closed = False
            self._entered = True
            self._entered_at = next(REGISTRY_SEQUENCE)

    def close(self, exc: BaseException | None = None) -> None:
        """Run synchronous callbacks and then close synchronous generators in LIFO order."""
        self._close_sync(exc)

    async def aclose(self, exc: BaseException | None = None) -> None:
        """Run callbacks and then close generators in LIFO order, awaiting async cleanup."""
        await self._close_async(type(exc) if exc is not None else None, exc, exc.__traceback__ if exc else None)

    def __enter__(self) -> Self:
        """Enter this context synchronously."""
        self._enter()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Close the scope synchronously with the exception raised in the body, if any."""
        del exc_type, tb
        self._close_sync(exc)

    async def __aenter__(self) -> Self:
        """Enter this context asynchronously."""
        self._enter()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Await scope cleanup with the exception raised in the body, if any."""
        await self._close_async(exc_type, exc, tb)

    @classmethod
    def _create_fast(
        cls,
        registry: DIRegistry,
        scope: str,
        scope_index: int,
        *,
        parent: "DIContext | None" = None,
        seeds: dict[DependencyKey, Any] | None = None,
        request_params: "Mapping[ParamKey, Any] | None" = None,
    ) -> "DIContext":
        """Open a compiled scope, taking ownership of fresh request seeds."""
        ctx = cls.__new__(cls)
        ctx._initialize(registry, scope, scope_index, parent, seeds or _EMPTY_SEEDS_MAP, request_params)
        return ctx

    def _initialize(
        self,
        registry: DIRegistry,
        resolved_scope: str,
        resolved_index: int,
        parent: "DIContext | None",
        seed_dict: dict[DependencyKey, Any],
        request_params: "Mapping[ParamKey, Any] | None",
    ) -> None:
        self._registry = registry
        self._scope = resolved_scope
        self._scope_index = resolved_index
        self._parent = parent
        self._declared_seeds = registry.scope_seeds(resolved_index)
        self._is_single_request = resolved_scope in _SINGLE_REQUEST_SCOPES
        self._seeds = seed_dict
        self._seeds_view = _EMPTY_SEEDS_VIEW if seed_dict is _EMPTY_SEEDS_MAP else None
        self._request_params = request_params if request_params is not None else _EMPTY_PARAMS
        self._lock = None if self._is_single_request else threading.Lock()
        self._cells = None
        self._values = None
        self._teardown = None
        self._attachments = None
        self._response_status = None
        self._teardown_callbacks = None
        self._children = None
        self._child_shards = (
            None if self._is_single_request else tuple((threading.Lock(), set()) for _ in range(_CHILD_SHARD_COUNT))
        )
        self._entered = False
        self._entered_at = 0
        self._closed = False

    @property
    def _entered_scopes(self) -> tuple[str, ...]:
        return self._registry.scopes[: self._scope_index + 1]

    def _enter(self) -> None:
        self._raise_if_closed()
        if self._entered:
            msg = f"{self!r} has already been entered. To build a nested context, use 'ctx.enter_nested(...)'"
            raise DIScopeError(msg)
        if self._parent is not None:
            self._parent._check_usable(allow_running_inside_provider=True)
        self._entered = True
        self._entered_at = next(REGISTRY_SEQUENCE)
        parent = self._parent
        if parent is not None:
            shards = parent._child_shards
            if shards is not None:
                shard_lock, shard_set = shards[(id(self) >> 4) & _CHILD_SHARD_MASK]
                with shard_lock:
                    shard_set.add(self)
            elif parent._is_single_request:
                children = parent._children
                if children is None:
                    children = parent._children = set()
                children.add(self)
            else:
                with parent._ensure_lock():
                    if parent._children is None:
                        parent._children = set()
                    parent._children.add(self)

    def _ensure_lock(self) -> threading.Lock:
        lock = self._lock
        if lock is not None:
            return lock
        with _LOCK_INIT_GUARDS[(id(self) >> 4) & 63]:
            lock = self._lock
            if lock is None:
                lock = threading.Lock()
                self._lock = lock
            return lock

    def _ensure_values(self) -> dict[_CacheKey, Any]:
        values = self._values
        if values is None:
            if self._is_single_request and self._lock is None:
                values = self._values = {}
            else:
                with _LOCK_INIT_GUARDS[(id(self) >> 4) & 63]:
                    values = self._values
                    if values is None:
                        values = self._values = {}
        return values

    def _raise_if_closed(self) -> None:
        if self._closed:
            msg = f"{self!r} is closed and can no longer resolve or provide dependencies"
            raise DIContextClosedError(msg)

    def _raise_if_context_in_chain_closed(self) -> None:
        self._raise_if_closed()
        context = self._parent
        while context is not None:
            if context._closed:
                msg = f"{self!r} cannot be used, because a parent context of it is closed: {context!r}"
                raise DIContextClosedError(msg)
            context = context._parent

    def _raise_if_registry_created_after_context_entered(self, registry: DIRegistry) -> None:
        outermost = self
        while outermost._parent is not None:
            outermost = outermost._parent
        if outermost._entered and registry._created_at > outermost._entered_at:
            msg = (
                f"Registry {registry.name!r} was created after {outermost!r} was entered, "
                "so it cannot be used beneath it."
            )
            raise DIRegistrationError(msg)

    def _raise_if_inside_running_provider(self, for_method: str | None) -> None:
        current_provider = _CTX_RUNNING_PROVIDER_SLOT.get()
        if current_provider is not None:
            target = f"'DIContext.{for_method}()' of " if for_method else ""
            target += repr(self)
            msg = (
                f"{target} used from inside the provider producing {format_key(current_provider.key)}. "
                "A provider resolving dependencies dynamically may deadlock by creating a cycle. "
                "Declare its dependencies as parameters instead"
            )
            raise DIResolutionError(msg)

    def _check_usable(
        self,
        *,
        allow_running_inside_provider: bool = False,
        for_method: str | None = None,
    ) -> None:
        if not allow_running_inside_provider:
            self._raise_if_inside_running_provider(for_method)
        self._raise_if_context_in_chain_closed()
        if not self._entered:
            msg = f"{self!r} has not been entered, so it cannot resolve dependencies"
            raise DIScopeError(msg)

    def _compute_missing_seeds(self) -> frozenset[DependencyKey]:
        if not self._declared_seeds:
            return _EMPTY_FROZEN_SEEDS
        if not self._seeds:
            return self._declared_seeds
        return self._declared_seeds - self._seeds.keys()

    def _validate_initial_seeds(
        self,
        seed_dict: dict[DependencyKey, Any],
        declared: Mapping[DependencyKey, Provider],
        registry: DIRegistry,
        scope: str,
        allow_lazy_seeds: bool,
    ) -> None:
        for key in seed_dict:
            if key not in declared:
                raise self._seed_error(seed_dict, declared, registry, scope)
        if not allow_lazy_seeds and len(seed_dict) != len(declared):
            raise self._seed_error(seed_dict, declared, registry, scope)

    def _seed_error(
        self,
        seeds: Mapping[DependencyKey, Any],
        declared: Mapping[DependencyKey, Provider],
        registry: DIRegistry,
        scope: str,
    ) -> DIException:
        for key in seeds:
            if key in declared:
                continue
            provider = registry._providers.get(key)
            if provider is None:
                detail = (
                    f"nothing is registered for it.{suggest_key(key, declared)} "
                    f"Declare it as Provider.seed({key!r}, scope={scope!r}), or drop the seed."
                )
            elif provider.is_seed:
                detail = (
                    f"it is declared as a seed at scope {provider.scope!r}. Pass it to the context "
                    f"with scope {provider.scope!r} instead."
                )
            else:
                detail = f"it is produced by provider {describe_provider(provider)}."
            listed = ", ".join(format_key(k) for k in declared) or "nothing"
            msg = (
                f"Context for scope {scope!r} was seeded with {format_key(key)}, which registry "
                f"{registry.name!r} does not declare as a seed at scope {scope!r}: {detail} "
                f"declared here: {listed}"
            )
            return DIRegistrationError(msg)

        missing_key = next(key for key in declared if key not in seeds)
        return MissingSeedError(
            missing_key,
            provider=declared[missing_key],
            seeded=seeds,
            owner=self if hasattr(self, "_registry") else None,
            registry_name=registry.name,
        )

    def _missing_seed_error(self, key: DependencyKey) -> MissingSeedError:
        provider = self._registry._providers[key]
        declared = self._registry._seeds_by_scope.get(self._scope, {})
        return MissingSeedError(
            key,
            provider=provider,
            seeded=[k for k in declared if k in self._seeds],
            owner=self,
            registry_name=self._registry.name,
        )

    def _get_context_for_scope(self, scope: str) -> "DIContext | None":
        context: DIContext | None = self
        while context is not None:
            if context._scope == scope:
                return context
            context = context._parent
        return None

    def _find_scope_owner(self, target_scope_index: int, provider: Provider) -> "DIContext":
        ctx: DIContext | None = self
        while ctx is not None:
            if ctx._scope_index == target_scope_index:
                ctx._raise_if_closed()
                return ctx
            if ctx._scope_index < target_scope_index:
                break
            ctx = ctx._parent
        raise ScopeMismatchError(
            provider.key,
            provider=provider,
            context_scope=self._scope,
            entered_scopes=self._entered_scopes,
            scopes=self._registry.scopes,
            registry_name=self._registry.name,
        )

    def _lookup_request_param(self, param_key: "ParamKey") -> Any:
        ctx: DIContext | None = self
        while ctx is not None:
            if param_key in ctx._request_params:
                return ctx._request_params[param_key]
            ctx = ctx._parent
        return _MISSING

    def _get_or_create_cell(self, cache_key: _CacheKey) -> "_ProviderCell":
        with self._ensure_lock():
            self._raise_if_closed()
            cells = self._cells
            if cells is None:
                cells = self._cells = {}
            cell = cells.get(cache_key)
            if cell is None:
                cell = _ProviderCell()
                cells[cache_key] = cell
            return cell

    def _append_teardown(self, entry: "_TeardownEntry") -> None:
        with self._ensure_lock():
            self._raise_if_closed()
            teardown = self._teardown
            if teardown is None:
                teardown = self._teardown = []
            teardown.append(entry)

    def _resolve_plan_sync(self, plan: ProviderPlan, registry: DIRegistry) -> Any:
        provider = plan.provider
        owner = self._find_scope_owner(plan.scope_index, provider)

        if provider.is_seed:
            if plan.key in owner._seeds:
                return owner._seeds[plan.key]
            raise owner._missing_seed_error(plan.key)

        if plan.is_subgraph_async:
            msg = f"Cannot resolve async dependency {format_dependency_key(plan.key)} synchronously"
            raise DIScopeError(msg)

        cache_key: _CacheKey = (
            plan.cache_key if plan.cache_key is not None else (provider, registry._predecessors[provider])
        )
        if owner._is_single_request:
            values = owner._values
            if values is not None:
                cached = values.get(cache_key, _MISSING)
                if cached is not _MISSING:
                    if isinstance(cached, _InFlightFuture):
                        msg = (
                            f"Cannot resolve dependency {format_dependency_key(plan.key)} synchronously "
                            "while an async resolution is in flight"
                        )
                        raise DIScopeError(msg)
                    return cached
            value = self._instantiate_sync(plan, registry, owner)
            if owner._closed:
                raise DIContextClosedError(f"{owner!r} was closed while resolving {format_key(plan.key)}")
            values = owner._values
            if values is None:
                values = owner._ensure_values()
            existing = values.setdefault(cache_key, value)
            if isinstance(existing, _InFlightFuture):
                msg = (
                    f"Cannot resolve dependency {format_dependency_key(plan.key)} synchronously "
                    "while an async resolution is in flight"
                )
                raise DIScopeError(msg)
            return existing

        cells = owner._cells
        cell = cells.get(cache_key) if cells is not None else None
        if cell is not None and cell._state == _CELL_READY:
            return cell._value
        if cell is None:
            cell = owner._get_or_create_cell(cache_key)
        return cell.get_or_init_sync(self._instantiate_sync, plan, registry, owner)

    async def _instantiate_checked_async(self, plan: ProviderPlan, registry: DIRegistry, owner: "DIContext") -> Any:
        val = await self._instantiate_async(plan, registry, owner)
        if owner._closed:
            _raise_closed_while_resolving(owner, plan.key, plan.provider.fn)
        return val

    async def _resolve_plan_async(self, plan: ProviderPlan, registry: DIRegistry) -> Any:
        provider = plan.provider
        owner = self._find_scope_owner(plan.scope_index, provider)

        if provider.is_seed:
            if plan.key in owner._seeds:
                return owner._seeds[plan.key]
            raise owner._missing_seed_error(plan.key)

        cache_key: _CacheKey = (
            plan.cache_key if plan.cache_key is not None else (provider, registry._predecessors[provider])
        )
        if owner._is_single_request:
            while True:
                values = owner._values
                entry = values.get(cache_key, _MISSING) if values is not None else _MISSING
                if entry is not _MISSING:
                    if isinstance(entry, _InFlightFuture):
                        wait_fut = entry.future
                        if wait_fut is None:
                            wait_fut = asyncio.get_running_loop().create_future()
                            entry.future = wait_fut
                        entry.waiters += 1
                        try:
                            resolved = await asyncio.shield(wait_fut)
                        finally:
                            entry.waiters -= 1
                        if resolved is _MISSING:
                            continue
                        return resolved
                    return entry

                owner._raise_if_closed()
                if values is None:
                    values = owner._ensure_values()
                inflight = _InFlightFuture()
                if values.setdefault(cache_key, inflight) is not inflight:
                    continue
                try:
                    value = await self._instantiate_async(plan, registry, owner)
                    if owner._closed:
                        _raise_closed_while_resolving(owner, plan.key, provider.fn)
                except BaseException as exc:
                    if values.get(cache_key) is inflight:
                        values.pop(cache_key, None)
                    fut = inflight.future
                    if fut is not None and inflight.waiters > 0 and not fut.done():
                        if isinstance(exc, asyncio.CancelledError):
                            fut.set_result(_MISSING)
                        else:
                            fut.set_exception(exc)
                    raise
                if owner._values is values and values.get(cache_key) is inflight:
                    values[cache_key] = value
                elif values.get(cache_key) is inflight:
                    values.pop(cache_key, None)
                fut = inflight.future
                if fut is not None and not fut.done():
                    fut.set_result(value)
                return value

        cells = owner._cells
        cell = cells.get(cache_key) if cells is not None else None
        if cell is not None and cell._state == _CELL_READY:
            return cell._value
        if cell is None:
            cell = owner._get_or_create_cell(cache_key)

        return await cell.get_or_init_async(self._instantiate_checked_async, plan, registry, owner)

    def _build_non_dep_kwargs(self, plan: ProviderPlan, registry: DIRegistry, owner: "DIContext") -> dict[str, Any]:
        kwargs: dict[str, Any] = dict(plan.default_params)
        if plan.context_param is not None:
            kwargs[plan.context_param] = owner
        if plan.seed_plans:
            for param_name, seed_plan, mode, fallback in plan.seed_plans:
                include_seed, resolved_seed = _resolve_seed_plan_fast(
                    registry,
                    owner._scope_index,
                    seed_plan,
                    mode,
                    fallback,
                    owner._parent,
                    owner._seeds,
                )
                if include_seed:
                    kwargs[param_name] = resolved_seed
        else:
            for param_name, seed_key, mode, fallback in plan.seed_specs:
                include_seed, resolved_seed = _resolve_seed_fast(
                    registry,
                    owner._scope_index,
                    seed_key,
                    mode,
                    fallback,
                    owner._parent,
                    owner._seeds,
                )
                if include_seed:
                    kwargs[param_name] = resolved_seed
        for decl in plan.request_params:
            found = self._lookup_request_param(decl.param_key)
            if found is not _MISSING:
                kwargs[decl.param_name] = found
            elif decl.has_default:
                if decl.default_factory is None:
                    kwargs[decl.param_name] = decl.default
            else:
                msg = (
                    f"Missing request parameter {decl.param_key!r} for provider "
                    f"{format_dependency_key(plan.key)} parameter {decl.param_name!r}"
                )
                raise DIScopeError(msg)
        return kwargs

    def _instantiate_sync(self, plan: ProviderPlan, registry: DIRegistry, owner: "DIContext") -> Any:
        owner._raise_if_closed()
        provider = plan.provider
        dep = provider.fn
        if dep is None:
            msg = f"Provider {format_dependency_key(plan.key)} has no callable fn"
            raise DIException(msg)

        kwargs: dict[str, Any] | None = None
        if plan.has_params:
            built = self._build_non_dep_kwargs(plan, registry, owner)
            if plan.dep_plans:
                for param_name, dep_plan in plan.dep_plans:
                    built[param_name] = self._resolve_plan_sync(dep_plan, registry)
            else:
                for param_name, dep_key in plan.dep_params:
                    built[param_name] = self._resolve_plan_sync(registry.get_plan(dep_key), registry)
            kwargs = built

        token = _CTX_RUNNING_PROVIDER_SLOT.set(provider)
        try:
            if provider.is_generator:
                gen, value = _enter_sync_generator(plan.key, dep, kwargs)
                try:
                    owner._append_teardown(_TeardownEntry(generator=gen, is_async=False, provider=provider))
                except DIContextClosedError:
                    cleanup_err = _step_sync_teardown(gen, None)
                    if cleanup_err is not None:
                        _add_teardown_note(cleanup_err, provider, "its DIContext closed while being invoked")
                        raise cleanup_err from None
                    raise
                return value
            return dep(**kwargs) if kwargs else dep()
        except BaseException as exc:
            exc.add_note(
                f"Raised while resolving dependency {format_key(provider.key)}"
                f" (scope={provider.scope!r}, provider={describe_provider(provider)})."
            )
            raise
        finally:
            _CTX_RUNNING_PROVIDER_SLOT.reset(token)

    async def _instantiate_async(self, plan: ProviderPlan, registry: DIRegistry, owner: "DIContext") -> Any:
        owner._raise_if_closed()
        provider = plan.provider
        dep = provider.fn
        if dep is None:
            msg = f"Provider {format_dependency_key(plan.key)} has no callable fn"
            raise DIException(msg)

        kwargs: dict[str, Any] | None = None
        if plan.has_params:
            built = self._build_non_dep_kwargs(plan, registry, owner)
            if plan.dep_plans:
                for param_name, dep_plan in plan.dep_plans:
                    built[param_name] = await self._resolve_plan_async(dep_plan, registry)
            else:
                for param_name, dep_key in plan.dep_params:
                    built[param_name] = await self._resolve_plan_async(registry.get_plan(dep_key), registry)
            kwargs = built

        initial_gen_ctx = contextvars.copy_context() if provider.is_generator else None
        token = _CTX_RUNNING_PROVIDER_SLOT.set(provider)
        try:
            if provider.is_async_generator:
                agen: AsyncGenerator[Any, Any] = dep(**kwargs) if kwargs else dep()
                try:
                    value = await anext(agen)
                except StopAsyncIteration as exc:
                    msg = f"Generator provider {format_dependency_key(plan.key)} did not yield a value"
                    raise DIException(msg) from exc
                try:
                    owner._append_teardown(_TeardownEntry(generator=agen, is_async=True, provider=provider))
                except DIContextClosedError:
                    cleanup_err, _ = await _await_shielded(_step_async_teardown(agen, None))
                    if cleanup_err is not None:
                        _add_teardown_note(cleanup_err, provider, "its DIContext closed while being invoked")
                        raise cleanup_err from None
                    raise
                return value

            if provider.is_async:
                return await (dep(**kwargs) if kwargs else dep())

            if provider.is_generator:
                gen_ctx = initial_gen_ctx if initial_gen_ctx is not None else contextvars.copy_context()
                loop = asyncio.get_running_loop()

                executor, executor_pooled = await _acquire_sync_gen_executor_async()
                try:
                    entering = loop.run_in_executor(
                        executor,
                        _enter_sync_generator_in_context,
                        gen_ctx,
                        provider,
                        plan.key,
                        dep,
                        kwargs,
                    )
                    cancellation = await _wait_until_done(entering)
                except BaseException:
                    _release_sync_gen_executor(executor, pooled=executor_pooled)
                    raise
                if cancellation is not None:
                    if not entering.cancelled() and entering.exception() is None:
                        gen, _ = entering.result()
                        await _exit_sync_generator_dedicated(
                            gen,
                            gen_ctx,
                            cancellation,
                            executor=executor,
                            executor_pooled=executor_pooled,
                        )
                    else:
                        _release_sync_gen_executor(executor, pooled=executor_pooled)
                    _reraise(cancellation)
                try:
                    gen, value = entering.result()
                except BaseException:
                    _release_sync_gen_executor(executor, pooled=executor_pooled)
                    raise
                enter_tokens = _copy_context_variables(gen_ctx)
                try:
                    owner._append_teardown(
                        _TeardownEntry(
                            generator=gen,
                            is_async=False,
                            sync_to_thread=True,
                            context=gen_ctx,
                            provider=provider,
                            executor=executor,
                            executor_pooled=executor_pooled,
                            context_tokens=enter_tokens or None,
                        )
                    )
                except DIContextClosedError:
                    before_exit = gen_ctx.copy()
                    cleanup_err, _ = await _exit_sync_generator_dedicated(
                        gen,
                        gen_ctx,
                        None,
                        executor=executor,
                        executor_pooled=executor_pooled,
                    )
                    _restore_context_variables_after_exit(before_exit, gen_ctx, enter_tokens)
                    if cleanup_err is not None and not isinstance(cleanup_err, asyncio.CancelledError):
                        _add_teardown_note(cleanup_err, provider, "its DIContext closed while being invoked")
                        raise cleanup_err from None
                    raise
                return value

            if provider.sync_to_thread:
                call_ctx = contextvars.copy_context()
                bound = functools.partial(dep, **kwargs) if kwargs else dep
                return await asyncio.to_thread(call_ctx.run, bound)

            return dep(**kwargs) if kwargs else dep()
        except BaseException as exc:
            exc.add_note(
                f"Raised while resolving dependency {format_key(provider.key)}"
                f" (scope={provider.scope!r}, provider={describe_provider(provider)})."
            )
            raise
        finally:
            _CTX_RUNNING_PROVIDER_SLOT.reset(token)

    def _begin_teardown(
        self,
    ) -> "tuple[Sequence[tuple[_TeardownCallback, bool]], Sequence[_TeardownEntry]] | None":
        lock = self._lock
        if lock is None:
            if self._is_single_request:
                if self._closed:
                    return None
                self._closed = True
                values, self._values = self._values, None
                del values
                self._clear_scope_data()
                return (), ()
            with _LOCK_INIT_GUARDS[(id(self) >> 4) & 63]:
                lock = self._lock
                if lock is None:
                    if self._closed:
                        return None
                    self._closed = True
            if lock is None:
                values, self._values = self._values, None
                del values
                self._clear_scope_data()
                return (), ()
        with lock:
            if self._closed:
                return None
            self._closed = True
            entries, self._teardown = self._teardown, None
            callbacks, self._teardown_callbacks = self._teardown_callbacks, None
            cells, self._cells = self._cells, None
            values, self._values = self._values, None
        del cells, values
        if not entries and not callbacks:
            self._clear_scope_data()
            return (), ()
        return callbacks or (), entries or ()

    def _collect_unclosed_children(self) -> list["DIContext"]:
        unclosed: list[DIContext] = []
        if self._children:
            unclosed.extend(self._children)
        shards = self._child_shards
        if shards is not None:
            for shard_lock, shard_set in shards:
                with shard_lock:
                    if shard_set:
                        unclosed.extend(shard_set)
        return unclosed

    def _detach_and_check_close_order(self) -> None:
        parent = self._parent
        if parent is not None:
            shards = parent._child_shards
            if shards is not None:
                shard_lock, shard_set = shards[(id(self) >> 4) & _CHILD_SHARD_MASK]
                with shard_lock:
                    shard_set.discard(self)
            elif parent._is_single_request:
                if parent._children is not None:
                    parent._children.discard(self)
            else:
                with parent._ensure_lock():
                    if parent._children is not None:
                        parent._children.discard(self)
        unclosed = self._collect_unclosed_children()
        if unclosed:
            not_closed = ", ".join(repr(child) for child in unclosed)
            msg = (
                f"{self!r} was closed while {len(unclosed)} nested context(s) under "
                f"it had not yet been closed: {not_closed}. DIContexts must close in reverse order."
            )
            raise DIScopeError(msg)
        if self._entered and parent is not None and parent._closed:
            msg = f"{self!r} was closed after its parent {parent!r}. DIContexts must close in reverse order."
            raise DIScopeError(msg)

    def _clear_scope_data(self) -> None:
        self._attachments = None
        self._response_status = None

    def _close_sync(self, exc: BaseException | None) -> None:
        stacks = self._begin_teardown()
        if stacks is None:
            return
        callbacks, entries = stacks
        errors: list[BaseException] = []
        try:
            for callback, is_async in reversed(callbacks):
                step_err = _step_sync_callback(callback, is_async, self, exc)
                if step_err is not None and step_err is not exc:
                    errors.append(step_err)
            for entry in reversed(entries):
                if entry.is_async:
                    errors.append(
                        DIScopeError("Cannot close async generator provider synchronously; use aclose() or async with")
                    )
                    continue
                if entry.executor is not None and entry.context is not None:
                    entry.context.run(_copy_context_variables, contextvars.copy_context())
                    before_exit = entry.context.copy()
                    try:
                        step_err = entry.executor.submit(
                            entry.context.run, _step_sync_teardown, entry.generator, exc
                        ).result()
                    finally:
                        _release_sync_gen_executor(entry.executor, pooled=entry.executor_pooled)
                    _restore_context_variables_after_exit(before_exit, entry.context, entry.context_tokens)
                elif entry.context is not None:
                    step_err = entry.context.run(_step_sync_teardown, entry.generator, exc)
                else:
                    step_err = _step_sync_teardown(entry.generator, exc)
                if step_err is not None and step_err is not exc:
                    if entry.provider is not None:
                        _add_teardown_note(step_err, entry.provider)
                    errors.append(step_err)
            self._clear_scope_data()
            _raise_teardown_errors(errors)
        finally:
            self._detach_and_check_close_order()

    async def _close_async(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        del exc_type, tb
        stacks = self._begin_teardown()
        if stacks is None:
            return
        callbacks, entries = stacks
        errors: list[BaseException] = []
        cancelled_error: asyncio.CancelledError | None = None
        cancelled_provider: Provider | None = None
        active_exc = exc
        try:
            for callback, _ in reversed(callbacks):
                step_err, cancel_err = await _await_shielded(_step_async_callback(callback, self, active_exc))
                if cancel_err is not None and cancelled_error is None:
                    cancelled_error = cancel_err
                    active_exc = cancel_err
                if step_err is not None and step_err is not active_exc:
                    if isinstance(step_err, asyncio.CancelledError):
                        cancelled_error = step_err
                        active_exc = step_err
                    else:
                        errors.append(step_err)

            for entry in reversed(entries):
                if entry.is_async:
                    step_err, cancel_err = await _await_shielded(_step_async_teardown(entry.generator, active_exc))
                elif entry.sync_to_thread and entry.context is not None:
                    entry.context.run(_copy_context_variables, contextvars.copy_context())
                    before_exit = entry.context.copy()
                    step_err, cancel_err = await _exit_sync_generator_dedicated(
                        entry.generator,
                        entry.context,
                        active_exc,
                        executor=entry.executor,
                        executor_pooled=entry.executor_pooled,
                    )
                    _restore_context_variables_after_exit(before_exit, entry.context, entry.context_tokens)
                elif entry.context is not None:
                    step_err = entry.context.run(_step_sync_teardown, entry.generator, active_exc)
                    cancel_err = None
                else:
                    step_err = _step_sync_teardown(entry.generator, active_exc)
                    cancel_err = None

                if cancel_err is not None:
                    if entry.provider is not None:
                        _add_teardown_note(cancel_err, entry.provider, verb="Delivered")
                    cancelled_error = cancel_err
                    cancelled_provider = entry.provider
                    active_exc = cancel_err
                if step_err is not None and step_err is not active_exc and step_err is not exc:
                    if isinstance(step_err, asyncio.CancelledError):
                        if entry.provider is not None:
                            _add_teardown_note(step_err, entry.provider, verb="Delivered")
                        cancelled_error = step_err
                        cancelled_provider = entry.provider
                        active_exc = step_err
                    else:
                        if entry.provider is not None:
                            _add_teardown_note(step_err, entry.provider)
                        errors.append(step_err)

            self._clear_scope_data()
            if not errors:
                if cancelled_error is not None:
                    raise cancelled_error
                return
            failure: BaseException = (
                errors[0]
                if len(errors) == 1
                else BaseExceptionGroup(f"{len(errors)} dependency cleanups failed", errors)
            )
            if cancelled_provider is not None:
                failure.add_note(
                    "Takes precedence over cancellation delivered during teardown of "
                    f"{format_key(cancelled_provider.key)} "
                    f"(scope={cancelled_provider.scope!r}, provider={describe_provider(cancelled_provider)})."
                )
            elif isinstance(exc, asyncio.CancelledError):
                failure.add_note("Takes precedence over a cancellation of the cleanup task")
            task = asyncio.current_task()
            if _IS_PY_313_PLUS and task is not None and task.cancelling():
                task.uncancel()
                task.cancel()
            raise failure
        finally:
            self._detach_and_check_close_order()


class _InFlightFuture:
    """Lightweight sentinel tracking an in-flight async solve inside a single-request DI scope."""

    __slots__ = ("future", "waiters")

    def __init__(self) -> None:
        self.future: asyncio.Future[Any] | None = None
        self.waiters: int = 0


class _SingleThreadDaemonExecutor(concurrent.futures.Executor):
    """Single-thread affinity executor backed by a daemon thread so leaked generators never hang exit."""

    def __init__(self) -> None:
        self._queue: queue.SimpleQueue[tuple[Callable[[], Any], concurrent.futures.Future[Any]] | None] = (
            queue.SimpleQueue()
        )
        self._shutdown = False
        self._lock = threading.Lock()
        self._thread = threading.Thread(target=self._run, name="vertebra-sync-generator", daemon=True)
        self._thread.start()

    def _run(self) -> None:
        while True:
            item = self._queue.get()
            if item is None:
                return
            fn, fut = item
            if not fut.set_running_or_notify_cancel():
                continue
            try:
                result = fn()
            except BaseException as exc:
                _logger.debug("Sync generator worker task raised exception", exc_info=True)
                fut.set_exception(exc)
            else:
                fut.set_result(result)

    def submit[**P, R](
        self,
        fn: Callable[P, R],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> concurrent.futures.Future[R]:
        """Schedule ``fn`` on this executor's dedicated daemon thread."""
        fut: concurrent.futures.Future[R] = concurrent.futures.Future()
        with self._lock:
            if self._shutdown:
                raise RuntimeError("cannot schedule new futures after shutdown")
            bound: Callable[[], R] = (lambda: fn(*args, **kwargs)) if (args or kwargs) else cast("Callable[[], R]", fn)
            self._queue.put((bound, fut))
        return fut

    def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
        """Signal the worker thread to exit after queued tasks complete."""
        del cancel_futures
        with self._lock:
            if not self._shutdown:
                self._shutdown = True
                self._queue.put(None)
        if wait and self._thread.is_alive() and threading.current_thread() is not self._thread:
            self._thread.join()


_MAX_SYNC_GEN_POOL_SIZE: int = 32
_MAX_SYNC_GEN_OVERFLOW_SIZE: int = 128
_SYNC_GEN_POOL_LOCK = threading.Lock()
_SYNC_GEN_POOL_COND = threading.Condition(_SYNC_GEN_POOL_LOCK)
_SYNC_GEN_IDLE_EXECUTORS: list[_SingleThreadDaemonExecutor] = []
_SYNC_GEN_ASYNC_WAITERS: deque[tuple[asyncio.AbstractEventLoop, asyncio.Future[None]]] = deque()
_SYNC_GEN_ACTIVE_POOL_COUNT = 0
_SYNC_GEN_ACTIVE_OVERFLOW_COUNT = 0
_SYNC_GEN_ATEXIT_REGISTERED = False
_SYNC_GEN_POOL_SHUTDOWN = False


def _shutdown_sync_gen_pool() -> None:
    global _SYNC_GEN_POOL_SHUTDOWN
    with _SYNC_GEN_POOL_COND:
        _SYNC_GEN_POOL_SHUTDOWN = True
        idle = list(_SYNC_GEN_IDLE_EXECUTORS)
        _SYNC_GEN_IDLE_EXECUTORS.clear()
        _SYNC_GEN_POOL_COND.notify_all()
    for executor in idle:
        executor.shutdown(wait=False)


def _set_sync_gen_waiter_ready(fut: asyncio.Future[None]) -> None:
    if not fut.done():
        fut.set_result(None)
    else:
        _notify_sync_gen_waiters()


def _notify_sync_gen_waiters() -> None:
    while True:
        waiter_to_wake: tuple[asyncio.AbstractEventLoop, asyncio.Future[None]] | None = None
        with _SYNC_GEN_POOL_COND:
            _SYNC_GEN_POOL_COND.notify()
            if _SYNC_GEN_ASYNC_WAITERS:
                waiter_to_wake = _SYNC_GEN_ASYNC_WAITERS.popleft()
        if waiter_to_wake is None:
            return
        waiter_loop, waiter_fut = waiter_to_wake
        try:
            waiter_loop.call_soon_threadsafe(_set_sync_gen_waiter_ready, waiter_fut)
        except RuntimeError:
            continue
        return


def _try_reserve_sync_gen_slot_locked() -> tuple[str, _SingleThreadDaemonExecutor | None] | None:
    global _SYNC_GEN_ACTIVE_POOL_COUNT, _SYNC_GEN_ACTIVE_OVERFLOW_COUNT, _SYNC_GEN_ATEXIT_REGISTERED
    if not _SYNC_GEN_ATEXIT_REGISTERED:
        atexit.register(_shutdown_sync_gen_pool)
        _SYNC_GEN_ATEXIT_REGISTERED = True
    if not _SYNC_GEN_POOL_SHUTDOWN:
        if _SYNC_GEN_IDLE_EXECUTORS:
            _SYNC_GEN_ACTIVE_POOL_COUNT += 1
            return "idle", _SYNC_GEN_IDLE_EXECUTORS.pop()
        if _SYNC_GEN_ACTIVE_POOL_COUNT < _MAX_SYNC_GEN_POOL_SIZE:
            _SYNC_GEN_ACTIVE_POOL_COUNT += 1
            return "pooled", None
    if _SYNC_GEN_ACTIVE_OVERFLOW_COUNT < _MAX_SYNC_GEN_OVERFLOW_SIZE:
        _SYNC_GEN_ACTIVE_OVERFLOW_COUNT += 1
        return "overflow", None
    return None


def _materialize_sync_gen_executor(
    slot: tuple[str, _SingleThreadDaemonExecutor | None],
) -> tuple[_SingleThreadDaemonExecutor, bool]:
    global _SYNC_GEN_ACTIVE_POOL_COUNT, _SYNC_GEN_ACTIVE_OVERFLOW_COUNT
    kind, existing = slot
    if kind == "idle" and existing is not None:
        return existing, True
    pooled = kind == "pooled"
    try:
        return _SingleThreadDaemonExecutor(), pooled
    except BaseException:
        with _SYNC_GEN_POOL_COND:
            if pooled:
                _SYNC_GEN_ACTIVE_POOL_COUNT = max(0, _SYNC_GEN_ACTIVE_POOL_COUNT - 1)
            else:
                _SYNC_GEN_ACTIVE_OVERFLOW_COUNT = max(0, _SYNC_GEN_ACTIVE_OVERFLOW_COUNT - 1)
        _notify_sync_gen_waiters()
        raise


async def _acquire_sync_gen_executor_async() -> tuple[_SingleThreadDaemonExecutor, bool]:
    """Acquire a pooled or bounded-overflow sync generator executor without blocking the event loop."""
    loop = asyncio.get_running_loop()
    while True:
        fut: asyncio.Future[None] | None = None
        waiter: tuple[asyncio.AbstractEventLoop, asyncio.Future[None]] | None = None
        with _SYNC_GEN_POOL_COND:
            slot = _try_reserve_sync_gen_slot_locked()
            if slot is None:
                fut = loop.create_future()
                waiter = (loop, fut)
                _SYNC_GEN_ASYNC_WAITERS.append(waiter)
        if slot is not None:
            return _materialize_sync_gen_executor(slot)
        if fut is None or waiter is None:
            continue
        try:
            await fut
        except BaseException:
            re_wake = False
            with _SYNC_GEN_POOL_COND:
                try:
                    _SYNC_GEN_ASYNC_WAITERS.remove(waiter)
                except ValueError:
                    re_wake = True
            if re_wake:
                _notify_sync_gen_waiters()
            raise


def _release_sync_gen_executor(executor: _SingleThreadDaemonExecutor, *, pooled: bool) -> None:
    global _SYNC_GEN_ACTIVE_POOL_COUNT, _SYNC_GEN_ACTIVE_OVERFLOW_COUNT
    should_shutdown = True
    with _SYNC_GEN_POOL_COND:
        if pooled:
            _SYNC_GEN_ACTIVE_POOL_COUNT = max(0, _SYNC_GEN_ACTIVE_POOL_COUNT - 1)
            if not _SYNC_GEN_POOL_SHUTDOWN and len(_SYNC_GEN_IDLE_EXECUTORS) < _MAX_SYNC_GEN_POOL_SIZE:
                _SYNC_GEN_IDLE_EXECUTORS.append(executor)
                should_shutdown = False
        else:
            _SYNC_GEN_ACTIVE_OVERFLOW_COUNT = max(0, _SYNC_GEN_ACTIVE_OVERFLOW_COUNT - 1)
    _notify_sync_gen_waiters()
    if should_shutdown:
        executor.shutdown(wait=False)


class _TeardownEntry(msgspec.Struct, frozen=True):
    """Immutable descriptor for one entered sync or async generator in a LIFO teardown stack."""

    generator: Any
    is_async: bool
    sync_to_thread: bool = False
    context: contextvars.Context | None = None
    provider: Provider | None = None
    executor: _SingleThreadDaemonExecutor | None = None
    executor_pooled: bool = False
    context_tokens: dict[contextvars.ContextVar[Any], contextvars.Token[Any]] | None = None


class _ProviderCell:
    """Thread-safe and multi-event-loop-safe lazy initialization cell for one cached provider."""

    __slots__ = (
        "_async_waiters",
        "_cond",
        "_lock",
        "_loop_locks",
        "_state",
        "_value",
    )

    def __init__(self) -> None:
        self._lock: threading.Lock = threading.Lock()
        self._cond: threading.Condition = threading.Condition(self._lock)
        self._state: int = _CELL_UNSET
        self._value: Any = None
        self._loop_locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
            weakref.WeakKeyDictionary()
        )
        self._async_waiters: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = []

    def get_or_init_sync(self, factory: Callable[..., Any], *args: Any) -> Any:
        """Return the cached value or synchronize initialization across concurrent threads."""
        with self._cond:
            while self._state == _CELL_RESOLVING:
                self._cond.wait()
            if self._state == _CELL_READY:
                return self._value
            self._state = _CELL_RESOLVING

        try:
            value = factory(*args)
        except BaseException:
            with self._cond:
                self._state = _CELL_UNSET
                waiters = self._drain_async_waiters_locked()
                self._cond.notify_all()
            self._signal_async_waiters(waiters)
            raise

        with self._cond:
            self._value = value
            self._state = _CELL_READY
            waiters = self._drain_async_waiters_locked()
            self._cond.notify_all()
        self._signal_async_waiters(waiters)
        return value

    async def get_or_init_async(self, factory: Callable[..., Awaitable[Any]], *args: Any) -> Any:
        """Return the cached value or synchronize async initialization across loops and threads."""
        loop = asyncio.get_running_loop()
        with self._cond:
            if self._state == _CELL_READY:
                return self._value
            loop_lock = self._loop_locks.get(loop)
            if loop_lock is None:
                loop_lock = asyncio.Lock()
                self._loop_locks[loop] = loop_lock

        async with loop_lock:
            while True:
                waiter: tuple[asyncio.AbstractEventLoop, asyncio.Event] | None = None
                with self._cond:
                    if self._state == _CELL_READY:
                        return self._value
                    if self._state == _CELL_UNSET:
                        self._state = _CELL_RESOLVING
                        break
                    waiter = (loop, asyncio.Event())
                    self._async_waiters.append(waiter)

                try:
                    await waiter[1].wait()
                except BaseException:
                    with self._cond:
                        if waiter in self._async_waiters:
                            self._async_waiters.remove(waiter)
                    raise

            try:
                value = await factory(*args)
            except BaseException:
                with self._cond:
                    self._state = _CELL_UNSET
                    waiters = self._drain_async_waiters_locked()
                    self._cond.notify_all()
                self._signal_async_waiters(waiters)
                raise

            with self._cond:
                self._value = value
                self._state = _CELL_READY
                waiters = self._drain_async_waiters_locked()
                self._cond.notify_all()
            self._signal_async_waiters(waiters)
            return value

    def _drain_async_waiters_locked(self) -> list[tuple[asyncio.AbstractEventLoop, asyncio.Event]]:
        if not self._async_waiters:
            return []
        waiters = self._async_waiters[:]
        self._async_waiters.clear()
        return waiters

    @staticmethod
    def _signal_async_waiters(waiters: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]]) -> None:
        for waiter_loop, waiter_event in waiters:
            with contextlib.suppress(RuntimeError):
                waiter_loop.call_soon_threadsafe(waiter_event.set)


def _copy_context_variables(
    source: contextvars.Context,
) -> dict[contextvars.ContextVar[Any], contextvars.Token[Any]]:
    """Copy updated ``ContextVar`` entries from ``source`` into the current context and return their tokens."""
    tokens: dict[contextvars.ContextVar[Any], contextvars.Token[Any]] = {}
    for var, value in source.items():
        if var.get(Empty) is not value:
            tokens[var] = var.set(value)
    return tokens


def _restore_context_variables_after_exit(
    before: contextvars.Context,
    after: contextvars.Context,
    enter_tokens: Mapping[contextvars.ContextVar[Any], contextvars.Token[Any]] | None,
) -> None:
    """Propagate ``ContextVar`` updates and ``reset()`` removals from teardown back to the caller context."""
    for var, value in after.items():
        if before.get(var, Empty) is not value and var.get(Empty) is not value:
            var.set(value)
    if not enter_tokens:
        return
    for var, token in enter_tokens.items():
        if var in before and var not in after:
            with contextlib.suppress(ValueError):
                var.reset(token)


def _add_teardown_note(
    exc: BaseException,
    provider: Provider,
    detail: str | None = None,
    *,
    verb: str = "Raised",
) -> None:
    suffix = f": {detail}." if detail else "."
    exc.add_note(
        f"{verb} while tearing down dependency {format_key(provider.key)}"
        f" (scope={provider.scope!r}, provider={describe_provider(provider)}){suffix}"
    )


def _infer_scope(registry: DIRegistry, scope: str | None, parent: "DIContext | PreparedDIContext | None") -> str:
    if scope is not None:
        return scope
    if parent is None:
        return registry.scopes[0]
    parent_idx = registry._scope_indices.get(parent.scope)
    if parent_idx is None:
        msg = f"Registry {registry.name!r} has no scope {parent.scope!r}. Known scopes: {format_scope_chain(registry.scopes)}"
        raise DIScopeError(msg)
    next_idx = parent_idx + 1
    if next_idx >= len(registry.scopes):
        msg = (
            f"Scope {parent.scope!r} is the innermost scope of registry {registry.name!r}. "
            f"No scopes follow it. scope order: {format_scope_chain(registry.scopes)}"
        )
        raise DIScopeError(msg)
    return registry.scopes[next_idx]


def _raise_teardown_errors(errors: list[BaseException]) -> None:
    if not errors:
        return
    if len(errors) == 1:
        raise errors[0]
    if all(isinstance(err, Exception) for err in errors):
        exc_list: list[Exception] = [err for err in errors if isinstance(err, Exception)]
        raise ExceptionGroup(f"{len(exc_list)} dependency cleanups failed", exc_list)
    raise BaseExceptionGroup(f"{len(errors)} dependency cleanups failed", errors)


async def _wait_until_done(future: asyncio.Future[Any]) -> asyncio.CancelledError | None:
    """Wait until ``future`` finishes even if the awaiting task is cancelled, returning the first cancel."""
    cancellation: asyncio.CancelledError | None = None
    while not future.done():
        try:
            await asyncio.wait([future])
        except asyncio.CancelledError as err:
            if cancellation is None:
                cancellation = err
    return cancellation


def _enter_sync_generator_in_slot(
    provider: Provider,
    key: DependencyKey,
    dep: Callable[..., Any],
    kwargs: dict[str, Any] | None,
) -> tuple[Generator[Any, Any, Any], Any]:
    inner_token = _CTX_RUNNING_PROVIDER_SLOT.set(provider)
    try:
        return _enter_sync_generator(key, dep, kwargs)
    finally:
        _CTX_RUNNING_PROVIDER_SLOT.reset(inner_token)


def _enter_sync_generator_in_context(
    gen_ctx: contextvars.Context,
    provider: Provider,
    key: DependencyKey,
    dep: Callable[..., Any],
    kwargs: dict[str, Any] | None,
) -> tuple[Generator[Any, Any, Any], Any]:
    return gen_ctx.run(_enter_sync_generator_in_slot, provider, key, dep, kwargs)


def _exit_sync_generator_in_context(
    gen_ctx: contextvars.Context,
    gen: Generator[Any, Any, Any],
    active_exc: BaseException | None,
) -> BaseException | None:
    return gen_ctx.run(_step_sync_teardown, gen, active_exc)


async def _exit_sync_generator_dedicated(
    gen: Generator[Any, Any, Any],
    gen_ctx: contextvars.Context,
    active_exc: BaseException | None,
    *,
    executor: _SingleThreadDaemonExecutor | None = None,
    executor_pooled: bool = False,
) -> tuple[BaseException | None, asyncio.CancelledError | None]:
    """Tear down a sync generator on its dedicated single-thread executor and return or stop that worker."""
    if executor is None:
        active_executor, pooled = await _acquire_sync_gen_executor_async()
    else:
        active_executor = executor
        pooled = executor_pooled
    loop = asyncio.get_running_loop()

    try:
        exiting = loop.run_in_executor(active_executor, _exit_sync_generator_in_context, gen_ctx, gen, active_exc)
        cancellation = await _wait_until_done(exiting)
    finally:
        _release_sync_gen_executor(active_executor, pooled=pooled)
    return exiting.result(), cancellation


async def _await_shielded[T](coro: Coroutine[Any, Any, T]) -> tuple[T, asyncio.CancelledError | None]:
    """Run ``coro`` to completion while deferring mid-teardown ``asyncio.CancelledError``."""
    task = asyncio.ensure_future(coro)
    deferred_cancel: asyncio.CancelledError | None = None
    while not task.done():
        try:
            return await asyncio.shield(task), deferred_cancel
        except asyncio.CancelledError as err:
            if task.cancelled():
                raise
            if deferred_cancel is None:
                deferred_cancel = err
    return task.result(), deferred_cancel


def _get_cached_req_param_bindings(registry: DIRegistry, fn: Callable[..., Any]) -> dict[str, tuple[Any, Any]]:
    cache = registry._req_param_bindings_cache
    try:
        cached = cache.get(fn)
    except TypeError:
        cached = None
    if cached is not None:
        return cached
    bindings = registry.resolve_callable_bindings(fn)
    entries = {
        binding.name: (
            binding,
            extract_param_declaration(
                binding.name,
                binding.raw_annotation,
                has_default=binding.has_default,
                default=binding.default,
                default_factory=binding.default_factory,
                require_explicit_marker=True,
            ),
        )
        for binding in bindings
    }
    if len(cache) < 512:
        with contextlib.suppress(TypeError):
            cache[fn] = entries
    return entries


def _resolve_seed_plan_fast(
    registry: DIRegistry,
    scope_index: int,
    seed_plan: ProviderPlan,
    mode: int,
    fallback: Any,
    parent: DIContext | None,
    seeds: Mapping[DependencyKey, Any] | None,
) -> tuple[bool, Any]:
    seed_key = seed_plan.key
    provider = seed_plan.provider
    if seed_plan.scope_index > scope_index:
        raise ScopeMismatchError(
            seed_key,
            provider=provider,
            context_scope=registry.scopes[scope_index],
            entered_scopes=registry.scopes[: scope_index + 1],
            scopes=registry.scopes,
            registry_name=registry.name,
        )
    owner: DIContext | None = None
    if seed_plan.scope_index < scope_index:
        if parent is None:
            raise ScopeMismatchError(
                seed_key,
                provider=provider,
                context_scope=registry.scopes[scope_index],
                entered_scopes=(registry.scopes[scope_index],),
                scopes=registry.scopes,
                registry_name=registry.name,
            )
        owner = parent._find_scope_owner(seed_plan.scope_index, provider)
        if seed_key in owner._seeds:
            return True, owner._seeds[seed_key]
    elif seeds is not None and seed_key in seeds:
        return True, seeds[seed_key]

    if mode == 1:
        return True, fallback
    if mode == 2:
        return False, None
    raise MissingSeedError(
        seed_key,
        provider=provider,
        seeded=owner._seeds.keys() if owner is not None else (seeds.keys() if seeds is not None else ()),
        owner=owner,
        registry_name=registry.name,
    )


def _resolve_seed_fast(
    registry: DIRegistry,
    scope_index: int,
    seed_key: DependencyKey,
    mode: int,
    fallback: Any,
    parent: DIContext | None,
    seeds: Mapping[DependencyKey, Any] | None,
) -> tuple[bool, Any]:
    return _resolve_seed_plan_fast(registry, scope_index, registry.get_plan(seed_key), mode, fallback, parent, seeds)


def _enter_sync_generator(
    key: DependencyKey,
    fn: Callable[..., Any],
    kwargs: dict[str, Any] | None,
) -> tuple[Generator[Any, Any, Any], Any]:
    gen: Generator[Any, Any, Any] = fn(**kwargs) if kwargs else fn()
    try:
        value = next(gen)
    except StopIteration as exc:
        msg = f"Generator provider {format_dependency_key(key)} did not yield a value"
        raise DIException(msg) from exc
    return gen, value


def _step_sync_callback(
    callback: _TeardownCallback, is_async: bool, ctx: DIContext, active_exc: BaseException | None
) -> BaseException | None:
    if not is_async:
        try:
            result = callback(ctx, active_exc)
            if not inspect.isawaitable(result):
                return None
            if inspect.iscoroutine(result):
                result.close()
        except BaseException as err:
            _logger.debug("DI teardown callback failed", exc_info=True)
            return err
    return DIScopeError("Cannot run async DIContext teardown callback synchronously; use aclose() or async with")


async def _step_async_callback(
    callback: _TeardownCallback, ctx: DIContext, active_exc: BaseException | None
) -> BaseException | None:
    try:
        result = callback(ctx, active_exc)
        if inspect.isawaitable(result):
            await result
    except BaseException as err:
        _logger.debug("DI teardown callback failed", exc_info=True)
        return err
    return None


def _step_sync_teardown(
    gen: Generator[Any, Any, Any],
    active_exc: BaseException | None,
) -> BaseException | None:
    try:
        if active_exc is None:
            next(gen)
        else:
            gen.throw(active_exc)
    except StopIteration as stop_exc:
        if stop_exc is active_exc:
            return active_exc
        return None
    except BaseException as err:
        _logger.debug("Sync DI generator teardown raised exception", exc_info=True)
        return err
    with contextlib.suppress(RuntimeError):
        gen.close()
    return DIException("Generator provider yielded more than once")


async def _step_async_teardown(
    agen: AsyncGenerator[Any, Any],
    active_exc: BaseException | None,
) -> BaseException | None:
    try:
        if active_exc is None:
            await anext(agen)
        else:
            await agen.athrow(active_exc)
    except StopAsyncIteration as stop_exc:
        if stop_exc is active_exc:
            return active_exc
        return None
    except BaseException as err:
        _logger.debug("Async DI generator teardown raised exception", exc_info=True)
        return err
    with contextlib.suppress(RuntimeError):
        await agen.aclose()
    return DIException("Generator provider yielded more than once")


def _raise_closed_while_resolving(owner: DIContext, key: DependencyKey, fn: Callable[..., Any] | None) -> NoReturn:
    msg = f"{owner!r} was closed while resolving {format_key(key)} from provider {describe_callable(fn)}"
    raise DIContextClosedError(msg)


def _reraise(exc: BaseException) -> NoReturn:
    raise exc
