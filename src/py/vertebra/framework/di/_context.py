"""Runtime DI v3 context with fast sync resolution, lazy atomic seeding, free-threaded safety, and LIFO teardown."""

import asyncio
import contextlib
import contextvars
import functools
import inspect
import logging
import threading
import weakref
from collections.abc import AsyncGenerator, Callable, Collection, Coroutine, Generator, Mapping, Sequence
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, ClassVar, Final

import msgspec

from vertebra.framework import params as params_module
from vertebra.framework.di.core import (
    DependencyKey,
    DIContextClosedError,
    DIException,
    DIRegistrationError,
    DIScopeError,
    MissingProviderError,
    MissingSeedError,
    ScopeMismatchError,
    format_dependency_key,
    unwrap_optional_type,
)
from vertebra.framework.di.registry import DIRegistry, ProviderPlan, _match_seed_key

if TYPE_CHECKING:
    from vertebra.framework.params import ParamKey

__all__ = ("DIContext", "PreparedDIContext")

_logger = logging.getLogger(__name__)


class PreparedDIContext:
    """Pre-validated factory spawning ``DIContext`` instances with zero repeated scope validation."""

    __slots__ = ("_default_parent", "_registry", "_scope", "_scope_index")

    def __init__(
        self,
        registry: DIRegistry,
        scope: str | None = None,
        parent: "DIContext | None" = None,
    ) -> None:
        """Freeze ``registry`` if needed and precompute the validated scope index."""
        if not registry.is_frozen:
            registry.freeze()
        resolved_scope = _infer_scope(registry, scope, parent)
        scope_index = registry.validate_scope(
            resolved_scope,
            parent_scope=parent.scope if parent is not None else None,
        )
        self._registry: DIRegistry = registry
        self._scope: str = resolved_scope
        self._scope_index: int = scope_index
        self._default_parent: DIContext | None = parent

    @property
    def registry(self) -> DIRegistry:
        """Frozen ``DIRegistry`` bound to this context factory."""
        return self._registry

    @property
    def scope(self) -> str:
        """Resolved scope name created by this factory."""
        return self._scope

    @property
    def scope_index(self) -> int:
        """Zero-based pre-validated index of ``scope`` in the registry chain."""
        return self._scope_index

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
        use_prevalidated = effective_parent is self._default_parent and not seeds
        return DIContext(
            self._registry,
            self._scope,
            parent=effective_parent,
            seeds=seeds,
            request_params=request_params,
            scope_index=self._scope_index if use_prevalidated else None,
            allow_lazy_seeds=allow_lazy_seeds,
        )


_MISSING: Final[object] = object()

type _TeardownCallback = Callable[[DIContext, BaseException | None], Any]


class DIContext:
    """Resolve compiled providers and unwind callbacks before generator teardowns."""

    __vertebra_di_context__: ClassVar[bool] = True

    __slots__ = (
        "_attachments",
        "_cells",
        "_closed",
        "_declared_seeds",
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
    _cells: "dict[DependencyKey, _ProviderCell] | None"
    _values: dict[DependencyKey, Any] | None
    _teardown: "list[_TeardownEntry] | None"
    _attachments: dict[Any, Any] | None
    _response_status: int | None
    _teardown_callbacks: "list[tuple[_TeardownCallback, bool]] | None"
    _closed: bool

    def __init__(
        self,
        registry: DIRegistry,
        scope: str | None = None,
        parent: "DIContext | None" = None,
        seeds: Mapping[DependencyKey, Any] | None = None,
        *,
        request_params: "Mapping[ParamKey, Any] | None" = None,
        scope_index: int | None = None,
        allow_lazy_seeds: bool = False,
    ) -> None:
        """Initialize a scoped runtime context, auto-freezing ``registry`` and inferring ``scope`` when omitted."""
        if not registry.is_frozen:
            registry.freeze()
        resolved_scope = _infer_scope(registry, scope, parent)
        if parent is not None:
            if parent._closed:
                msg = f"Cannot create child scope {resolved_scope!r} from closed parent scope {parent._scope!r}"
                raise DIContextClosedError(msg)
            if not allow_lazy_seeds:
                parent_missing = parent._compute_missing_seeds()
                if parent_missing:
                    raise MissingSeedError(tuple(parent_missing), scope=parent._scope)

        seed_dict: dict[DependencyKey, Any] = dict(seeds) if seeds else _EMPTY_SEEDS_MAP
        if scope_index is None:
            resolved_index = registry.validate_scope(
                resolved_scope,
                parent_scope=parent._scope if parent is not None else None,
                seed_keys=seed_dict.keys() if seed_dict else (),
            )
        else:
            resolved_index = scope_index

        self._initialize(registry, resolved_scope, resolved_index, parent, seed_dict, request_params, allow_lazy_seeds)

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
        """Run a callback with this scope and the body exception when the scope closes.

        Callbacks run in reverse registration order before generator cleanup. Set
        ``is_async`` for callbacks that require asynchronous close.
        """
        with self._ensure_lock():
            if self._closed:
                msg = f"Cannot register teardown on closed DIContext for scope {self._scope!r}"
                raise DIContextClosedError(msg)
            if self._teardown_callbacks is None:
                self._teardown_callbacks = []
            self._teardown_callbacks.append((callback, is_async))

    def seed(self, seeds: Mapping[DependencyKey, Any]) -> None:
        """Atomically supply lazy seed values declared for this context's scope.

        Validates every key before mutating state so undeclared or duplicate seeds leave the context unchanged.
        """
        with self._ensure_lock():
            if self._closed:
                msg = f"Cannot seed closed DIContext for scope {self._scope!r}"
                raise DIContextClosedError(msg)
            for key in seeds:
                if key not in self._declared_seeds:
                    msg = f"Seed {format_dependency_key(key)} is not declared for scope {self._scope!r}"
                    raise DIRegistrationError(msg)
                if key in self._seeds:
                    msg = f"Seed {format_dependency_key(key)} is already seeded in scope {self._scope!r}"
                    raise DIRegistrationError(msg)
            if not seeds:
                return
            if self._seeds is _EMPTY_SEEDS_MAP:
                self._seeds = dict(seeds)
                self._seeds_view = None
            else:
                self._seeds.update(seeds)

    def update_request_params(self, params: "Mapping[ParamKey, Any]") -> None:
        """Merge additional validated request parameters into this context after deferred extraction."""
        if not params:
            return
        with self._ensure_lock():
            if self._closed:
                msg = f"Cannot update request parameters on closed DIContext for scope {self._scope!r}"
                raise DIContextClosedError(msg)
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
        """Create a child ``DIContext`` nested under this context."""
        if self._closed:
            msg = f"Cannot enter nested scope from closed DIContext for scope {self._scope!r}"
            raise DIContextClosedError(msg)
        if not allow_lazy_seeds:
            missing = self._compute_missing_seeds()
            if missing:
                raise MissingSeedError(tuple(missing), scope=self._scope)
        target_registry = registry if registry is not None else self._registry
        return DIContext(
            target_registry,
            scope,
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
            msg = (
                f"Dependency {format_dependency_key(key)} belongs to narrower scope {plan.provider.scope!r} "
                f"and cannot be resolved in scope index {scope_index}"
            )
            raise ScopeMismatchError(msg)

        if plan.scope_index < scope_index:
            if parent is None:
                msg = (
                    f"Dependency {format_dependency_key(key)} requires outer scope "
                    f"{plan.provider.scope!r} which is not entered"
                )
                raise ScopeMismatchError(msg)
            return parent.solve_sync(key)

        provider = plan.provider
        if provider.is_seed:
            if seeds is not None and key in seeds:
                return seeds[key]
            raise MissingSeedError(key, scope=provider.scope)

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
        """Return True if ``key`` is already seeded or cached in this context or any enclosing parent."""
        if self._closed:
            return False
        ctx: DIContext | None = self
        while ctx is not None:
            if ctx._closed:
                return False
            if key in ctx._seeds:
                return True
            values = ctx._values
            if values is not None:
                cached = values.get(key, _MISSING)
                if cached is not _MISSING and not isinstance(cached, _InFlightFuture):
                    return True
            cells = ctx._cells
            cell = cells.get(key) if cells is not None else None
            if cell is not None and cell._state == _CELL_READY:
                return True
            ctx = ctx._parent
        return False

    def get(self, key: DependencyKey, default: Any = _MISSING) -> Any:
        """Synchronously return an already-solved or seeded value without invoking providers."""
        if self._closed:
            msg = (
                f"Cannot inspect dependency {format_dependency_key(key)} in closed DIContext for scope {self._scope!r}"
            )
            raise DIContextClosedError(msg)
        ctx: DIContext | None = self
        while ctx is not None:
            if ctx._closed:
                msg = f"Owning scope {ctx._scope!r} for dependency {format_dependency_key(key)} is closed"
                raise DIContextClosedError(msg)
            if key in ctx._seeds:
                return ctx._seeds[key]
            values = ctx._values
            if values is not None:
                cached = values.get(key, _MISSING)
                if cached is not _MISSING and not isinstance(cached, _InFlightFuture):
                    return cached
            cells = ctx._cells
            cell = cells.get(key) if cells is not None else None
            if cell is not None and cell._state == _CELL_READY:
                return cell._value
            ctx = ctx._parent
        if default is not _MISSING:
            return default
        raise KeyError(key)

    def rebind_registry(self, registry: DIRegistry) -> None:
        """Rebind this context to a compatible frozen registry while preserving cache and teardowns."""
        with self._ensure_lock():
            if self._closed:
                msg = f"Cannot rebind registry on closed DIContext for scope {self._scope!r}"
                raise DIContextClosedError(msg)
            if not registry.is_frozen:
                msg = "DIRegistry must be frozen before rebinding a DIContext"
                raise DIRegistrationError(msg)
            registry.check_divergence(self._registry, shared_scopes=(self._scope,))
            new_scope_index = registry.validate_scope(
                self._scope,
                parent_scope=self._parent._scope if self._parent is not None else None,
            )
            new_declared = registry.scope_seeds(new_scope_index)
            self._registry = registry
            self._scope_index = new_scope_index
            self._declared_seeds = new_declared

    def solve_sync(self, key: DependencyKey) -> Any:
        """Resolve ``key`` synchronously within this context or its owning enclosing scope."""
        if self._closed:
            msg = (
                f"Cannot resolve dependency {format_dependency_key(key)} in closed DIContext for scope {self._scope!r}"
            )
            raise DIContextClosedError(msg)
        registry = self._registry
        plan = registry.get_plan(key)
        return self._resolve_plan_sync(plan, registry)

    async def solve(self, key: DependencyKey) -> Any:
        """Resolve ``key`` asynchronously within this context or its owning enclosing scope."""
        if self._closed:
            msg = (
                f"Cannot resolve dependency {format_dependency_key(key)} in closed DIContext for scope {self._scope!r}"
            )
            raise DIContextClosedError(msg)
        registry = self._registry
        plan = registry.get_plan(key)
        return await self._resolve_plan_async(plan, registry)

    async def solve_many(self, *keys: DependencyKey) -> tuple[Any, ...]:
        """Resolve zero or more dependency keys asynchronously in argument order."""
        if self._closed:
            msg = f"Cannot resolve dependencies in closed DIContext for scope {self._scope!r}"
            raise DIContextClosedError(msg)
        if not keys:
            return ()
        return tuple([await self.solve(key) for key in keys])

    async def solve_arguments(
        self,
        fn: Callable[..., Any],
        *,
        supplied: Collection[str] = (),
    ) -> dict[str, Any]:
        """Resolve keyword arguments required by ``fn``, skipping parameter names in ``supplied``."""
        if self._closed:
            msg = f"Cannot resolve arguments in closed DIContext for scope {self._scope!r}"
            raise DIContextClosedError(msg)
        supplied_set = frozenset(supplied)
        registry = self._registry
        bindings = registry.resolve_callable_bindings(fn)
        fn_label = getattr(fn, "__qualname__", None) or getattr(fn, "__name__", repr(fn))
        resolved: dict[str, Any] = {}

        for binding in bindings:
            if binding.is_variadic or binding.name in supplied_set:
                continue
            unwrapped = unwrap_optional_type(binding.annotation)
            allows_none = unwrapped is not binding.annotation or binding.annotation is type(None)
            if unwrapped is DIContext:
                resolved[binding.name] = self
                continue
            if binding.marker is not None:
                dep_key = binding.dependency_key
                if dep_key is None:
                    if binding.has_default:
                        continue
                    msg = (
                        f"Callable {fn_label!r} parameter {binding.name!r} "
                        "declares a TypeDependency marker without a concrete type annotation"
                    )
                    raise DIRegistrationError(msg)
                if dep_key in registry.providers:
                    plan = registry.get_plan(dep_key)
                    if plan.provider.is_seed and not self.has_seed(dep_key):
                        if binding.has_default:
                            continue
                        if allows_none:
                            resolved[binding.name] = None
                            continue
                    resolved[binding.name] = await self.solve(dep_key)
                elif binding.has_default:
                    continue
                else:
                    raise MissingProviderError(dep_key, consumer=f"{fn_label} parameter {binding.name!r}")
                continue

            seed_key = _match_seed_key(binding.annotation, registry.providers)
            if seed_key is not None:
                if self.has_seed(seed_key):
                    resolved[binding.name] = await self.solve(seed_key)
                elif binding.has_default:
                    continue
                elif allows_none:
                    resolved[binding.name] = None
                else:
                    seed_plan = registry.get_plan(seed_key)
                    owner = self._find_scope_owner(seed_plan.scope_index, seed_key)
                    raise MissingSeedError(seed_key, scope=owner._scope)
                continue

            decl = params_module.extract_param_declaration(
                binding.name,
                binding.raw_annotation,
                has_default=binding.has_default,
                default=binding.default,
                default_factory=binding.default_factory,
                require_explicit_marker=True,
            )
            if decl is not None:
                found = self._lookup_request_param(decl.param_key)
                if found is not _MISSING:
                    resolved[binding.name] = found
                elif decl.has_default:
                    if decl.default_factory is None:
                        resolved[binding.name] = decl.default
                elif allows_none:
                    resolved[binding.name] = None
                else:
                    msg = (
                        f"Missing request parameter {decl.param_key!r} for callable "
                        f"{fn_label!r} parameter {binding.name!r}"
                    )
                    raise DIScopeError(msg)
                continue

            if binding.has_default:
                continue

            raise MissingProviderError(binding.name, consumer=f"{fn_label} parameter {binding.name!r}")

        return resolved

    async def inject(
        self,
        fn: Callable[..., Any],
        *args: Any,
        sync_to_thread: bool | None = None,
        **kwargs: Any,
    ) -> Any:
        """Resolve remaining dependencies for ``fn`` and invoke it with ``*args`` and ``**kwargs``."""
        if self._closed:
            msg = f"Cannot inject callable in closed DIContext for scope {self._scope!r}"
            raise DIContextClosedError(msg)
        supplied: set[str] = set(kwargs.keys())
        if args:
            try:
                sig = inspect.signature(fn)
            except (TypeError, ValueError):
                sig = None
            if sig is not None:
                positional_names = [
                    p.name
                    for p in sig.parameters.values()
                    if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
                ]
                supplied.update(positional_names[: len(args)])

        resolved = await self.solve_arguments(fn, supplied=supplied)
        call_kwargs = {**resolved, **kwargs}
        is_async = inspect.iscoroutinefunction(fn) or (
            not inspect.isclass(fn) and inspect.iscoroutinefunction(type(fn).__call__)
        )
        if is_async:
            async_fn: Any = fn
            return await async_fn(*args, **call_kwargs)
        if sync_to_thread:
            call_ctx = contextvars.copy_context()
            bound = functools.partial(fn, *args, **call_kwargs)
            return await asyncio.to_thread(call_ctx.run, bound)
        result = fn(*args, **call_kwargs)
        if inspect.isawaitable(result):
            return await result
        return result

    def reopen(self) -> None:
        """Reopen a closed root context so it can serve another lifecycle.

        Closing already ran every teardown and dropped every cached instance, while seeds
        stay bound, so resolutions after `reopen()` build fresh instances. An open context
        is left unchanged. Child contexts get a new `DIContext` per scope instead.
        """
        with self._ensure_lock():
            self._closed = False

    def close(self, exc: BaseException | None = None) -> None:
        """Run synchronous callbacks and then close synchronous generators in LIFO order."""
        self._close_sync(exc)

    async def aclose(self, exc: BaseException | None = None) -> None:
        """Run callbacks and then close generators in LIFO order, awaiting async cleanup."""
        await self._close_async(exc)

    def __enter__(self) -> "DIContext":
        """Enter this context as a synchronous context manager."""
        return self

    def __exit__(self, exc_type: Any, exc: BaseException | None, tb: Any) -> None:
        """Close the scope with the exception raised in the body, if any."""
        self._close_sync(exc)

    async def __aenter__(self) -> "DIContext":
        """Enter this context as an asynchronous context manager."""
        return self

    async def __aexit__(self, exc_type: Any, exc: BaseException | None, tb: Any) -> None:
        """Await scope cleanup with the exception raised in the body, if any."""
        await self._close_async(exc)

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
        ctx._initialize(registry, scope, scope_index, parent, seeds or _EMPTY_SEEDS_MAP, request_params, True)
        return ctx

    def _initialize(
        self,
        registry: DIRegistry,
        resolved_scope: str,
        resolved_index: int,
        parent: "DIContext | None",
        seed_dict: dict[DependencyKey, Any],
        request_params: "Mapping[ParamKey, Any] | None",
        allow_lazy_seeds: bool,
    ) -> None:
        """Set up scope state shared by public and compiled construction."""
        declared_seeds = registry.scope_seeds(resolved_index)
        if declared_seeds and not allow_lazy_seeds:
            missing_set = declared_seeds - seed_dict.keys()
            if missing_set:
                raise MissingSeedError(tuple(missing_set), scope=resolved_scope)

        self._registry = registry
        self._scope = resolved_scope
        self._scope_index = resolved_index
        self._parent = parent
        self._declared_seeds = declared_seeds
        self._is_single_request = resolved_scope in _SINGLE_REQUEST_SCOPES
        self._seeds = seed_dict
        self._seeds_view = _EMPTY_SEEDS_VIEW if seed_dict is _EMPTY_SEEDS_MAP else None
        self._request_params = request_params if request_params is not None else _EMPTY_PARAMS
        self._lock = threading.Lock() if parent is None else None
        self._cells = None
        self._values = None
        self._teardown = None
        self._attachments = None
        self._response_status = None
        self._teardown_callbacks = None
        self._closed = False

    def _ensure_lock(self) -> threading.Lock:
        """Return this context's lock, initializing it lazily under a striped guard for child scopes."""
        lock = self._lock
        if lock is not None:
            return lock
        with _LOCK_INIT_GUARDS[(id(self) >> 4) & 63]:
            lock = self._lock
            if lock is None:
                lock = threading.Lock()
                self._lock = lock
            return lock

    def _compute_missing_seeds(self) -> frozenset[DependencyKey]:
        """Compute unsupplied declared seed keys lazily from ``_declared_seeds`` and ``_seeds``."""
        if not self._declared_seeds:
            return _EMPTY_FROZEN_SEEDS
        if not self._seeds:
            return self._declared_seeds
        return self._declared_seeds - self._seeds.keys()

    def _find_scope_owner(self, target_scope_index: int, key: DependencyKey) -> "DIContext":
        """Locate the active context owning ``target_scope_index`` or raise a resolution error."""
        ctx: DIContext | None = self
        while ctx is not None:
            if ctx._scope_index == target_scope_index:
                if ctx._closed:
                    msg = f"Owning scope {ctx._scope!r} for dependency {format_dependency_key(key)} is closed"
                    raise DIContextClosedError(msg)
                return ctx
            if ctx._scope_index < target_scope_index:
                break
            ctx = ctx._parent

        msg = (
            f"Scope index {target_scope_index} required for dependency {format_dependency_key(key)} "
            f"is not active in context chain starting at scope {self._scope!r}"
        )
        raise ScopeMismatchError(msg)

    def _lookup_request_param(self, param_key: "ParamKey") -> Any:
        """Search this context and its ancestors for a validated request parameter value."""
        ctx: DIContext | None = self
        while ctx is not None:
            if param_key in ctx._request_params:
                return ctx._request_params[param_key]
            ctx = ctx._parent
        return _MISSING

    def _get_or_create_cell(self, key: DependencyKey) -> "_ProviderCell":
        """Return or atomically allocate the synchronization cell for ``key`` on this context."""
        with self._ensure_lock():
            if self._closed:
                msg = (
                    f"Cannot resolve dependency {format_dependency_key(key)} "
                    f"in closed DIContext for scope {self._scope!r}"
                )
                raise DIContextClosedError(msg)
            cells = self._cells
            if cells is None:
                cells = {}
                self._cells = cells
            cell = cells.get(key)
            if cell is None:
                cell = _ProviderCell()
                cells[key] = cell
            return cell

    def _append_teardown(self, entry: "_TeardownEntry") -> None:
        """Append an entered generator teardown entry to this context under its lock."""
        with self._ensure_lock():
            if self._closed:
                msg = f"Cannot register teardown on closed DIContext for scope {self._scope!r}"
                raise DIContextClosedError(msg)
            teardown = self._teardown
            if teardown is None:
                teardown = []
                self._teardown = teardown
            teardown.append(entry)

    def _resolve_plan_sync(self, plan: ProviderPlan, registry: DIRegistry) -> Any:
        """Resolve a compiled ``ProviderPlan`` synchronously in its owning scope context."""
        owner = self._find_scope_owner(plan.scope_index, plan.key)
        provider = plan.provider

        if provider.is_seed:
            if plan.key in owner._seeds:
                return owner._seeds[plan.key]
            raise MissingSeedError(plan.key, scope=owner._scope)

        if plan.is_subgraph_async:
            msg = f"Cannot resolve async dependency {format_dependency_key(plan.key)} synchronously"
            raise DIScopeError(msg)

        if owner._is_single_request:
            values = owner._values
            if values is not None:
                cached = values.get(plan.key, _MISSING)
                if cached is not _MISSING:
                    if isinstance(cached, _InFlightFuture):
                        msg = (
                            f"Cannot resolve dependency {format_dependency_key(plan.key)} synchronously "
                            f"while an async resolution is in flight"
                        )
                        raise DIScopeError(msg)
                    return cached
            value = owner._instantiate_sync(plan, registry)
            if not owner._closed:
                values = owner._ensure_values()
                existing = values.setdefault(plan.key, value)
                if isinstance(existing, _InFlightFuture):
                    msg = (
                        f"Cannot resolve dependency {format_dependency_key(plan.key)} synchronously "
                        f"while an async resolution is in flight"
                    )
                    raise DIScopeError(msg)
                return existing
            return value

        cells = owner._cells
        cell = cells.get(plan.key) if cells is not None else None
        if cell is not None and cell._state == _CELL_READY:
            return cell._value

        if cell is None:
            cell = owner._get_or_create_cell(plan.key)
        return cell.get_or_init_sync(lambda: owner._instantiate_sync(plan, registry))

    def _ensure_values(self) -> dict[DependencyKey, Any]:
        """Lazily initialize the single-request value dictionary under a striped guard lock."""
        values = self._values
        if values is None:
            with _LOCK_INIT_GUARDS[(id(self) >> 4) & 63]:
                values = self._values
                if values is None:
                    values = {}
                    self._values = values
        return values

    async def _resolve_plan_async(self, plan: ProviderPlan, registry: DIRegistry) -> Any:
        """Resolve a compiled ``ProviderPlan`` asynchronously in its owning scope context."""
        owner = self._find_scope_owner(plan.scope_index, plan.key)
        provider = plan.provider

        if provider.is_seed:
            if plan.key in owner._seeds:
                return owner._seeds[plan.key]
            raise MissingSeedError(plan.key, scope=owner._scope)

        if owner._is_single_request:
            while True:
                values = owner._values
                entry = values.get(plan.key, _MISSING) if values is not None else _MISSING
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

                if owner._closed:
                    msg = (
                        f"Cannot resolve dependency {format_dependency_key(plan.key)} "
                        f"in closed DIContext for scope {owner._scope!r}"
                    )
                    raise DIContextClosedError(msg)

                if values is None:
                    values = owner._ensure_values()
                inflight = _InFlightFuture()
                if values.setdefault(plan.key, inflight) is not inflight:
                    continue
                try:
                    value = await owner._instantiate_async(plan, registry)
                except BaseException as exc:
                    if values.get(plan.key) is inflight:
                        values.pop(plan.key, None)
                    fut = inflight.future
                    if fut is not None and inflight.waiters > 0 and not fut.done():
                        if isinstance(exc, asyncio.CancelledError):
                            fut.set_result(_MISSING)
                        else:
                            fut.set_exception(exc)
                    raise
                if owner._values is values and values.get(plan.key) is inflight:
                    values[plan.key] = value
                elif values.get(plan.key) is inflight:
                    values.pop(plan.key, None)
                fut = inflight.future
                if fut is not None and not fut.done():
                    fut.set_result(value)
                return value

        cells = owner._cells
        cell = cells.get(plan.key) if cells is not None else None
        if cell is not None and cell._state == _CELL_READY:
            return cell._value

        if cell is None:
            cell = owner._get_or_create_cell(plan.key)

        async def _factory() -> Any:
            return await owner._instantiate_async(plan, registry)

        return await cell.get_or_init_async(_factory)

    def _build_non_dep_kwargs(self, plan: ProviderPlan, registry: DIRegistry) -> dict[str, Any]:
        """Collect default, seed, and request-param kwargs shared across sync and async instantiation."""
        kwargs: dict[str, Any] = dict(plan.default_params)
        if plan.context_param is not None:
            kwargs[plan.context_param] = self
        for param_name, seed_key, mode, fallback in plan.seed_specs:
            include_seed, resolved_seed = _resolve_seed_fast(
                registry,
                self._scope_index,
                seed_key,
                mode,
                fallback,
                self._parent,
                self._seeds,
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

    def _instantiate_sync(self, plan: ProviderPlan, registry: DIRegistry) -> Any:
        """Invoke a synchronous provider callable or generator and register any teardown on ``self``."""
        if self._closed:
            msg = (
                f"Cannot resolve dependency {format_dependency_key(plan.key)} "
                f"in closed DIContext for scope {self._scope!r}"
            )
            raise DIContextClosedError(msg)
        provider = plan.provider
        dep = provider.fn
        if dep is None:
            msg = f"Provider {format_dependency_key(plan.key)} has no callable fn"
            raise DIException(msg)

        kwargs: dict[str, Any] | None = None
        if plan.has_params:
            built = self._build_non_dep_kwargs(plan, registry)
            for param_name, dep_key in plan.dep_params:
                built[param_name] = self._resolve_plan_sync(registry.get_plan(dep_key), registry)
            kwargs = built

        if provider.is_generator:
            gen, value = _enter_sync_generator(plan.key, dep, kwargs)
            try:
                self._append_teardown(_TeardownEntry(generator=gen, is_async=False))
            except DIContextClosedError:
                _step_sync_teardown(gen, None)
                raise
            return value

        return dep(**kwargs) if kwargs else dep()

    async def _instantiate_async(self, plan: ProviderPlan, registry: DIRegistry) -> Any:
        """Invoke a sync, async, generator, or threaded provider and register any teardown on ``self``."""
        if self._closed:
            msg = (
                f"Cannot resolve dependency {format_dependency_key(plan.key)} "
                f"in closed DIContext for scope {self._scope!r}"
            )
            raise DIContextClosedError(msg)
        provider = plan.provider
        dep = provider.fn
        if dep is None:
            msg = f"Provider {format_dependency_key(plan.key)} has no callable fn"
            raise DIException(msg)

        kwargs: dict[str, Any] | None = None
        if plan.has_params:
            built = self._build_non_dep_kwargs(plan, registry)
            for param_name, dep_key in plan.dep_params:
                built[param_name] = await self._resolve_plan_async(registry.get_plan(dep_key), registry)
            kwargs = built

        if provider.is_async_generator:
            agen: AsyncGenerator[Any, Any] = dep(**kwargs) if kwargs else dep()
            try:
                value = await anext(agen)
            except StopAsyncIteration as exc:
                msg = f"Generator provider {format_dependency_key(plan.key)} did not yield a value"
                raise DIException(msg) from exc
            try:
                self._append_teardown(_TeardownEntry(generator=agen, is_async=True))
            except DIContextClosedError:
                await _await_shielded(_step_async_teardown(agen, None))
                raise
            return value

        if provider.is_async:
            return await (dep(**kwargs) if kwargs else dep())

        if provider.is_generator:
            if provider.sync_to_thread:
                gen_ctx = contextvars.copy_context()
                gen, value = await asyncio.to_thread(gen_ctx.run, _enter_sync_generator, plan.key, dep, kwargs)
                try:
                    self._append_teardown(
                        _TeardownEntry(
                            generator=gen,
                            is_async=False,
                            sync_to_thread=True,
                            context=gen_ctx,
                        )
                    )
                except DIContextClosedError:
                    await _await_shielded(asyncio.to_thread(gen_ctx.run, _step_sync_teardown, gen, None))
                    raise
                return value

            gen, value = _enter_sync_generator(plan.key, dep, kwargs)
            try:
                self._append_teardown(_TeardownEntry(generator=gen, is_async=False))
            except DIContextClosedError:
                _step_sync_teardown(gen, None)
                raise
            return value

        if provider.sync_to_thread:
            call_ctx = contextvars.copy_context()
            bound = functools.partial(dep, **kwargs) if kwargs else dep
            return await asyncio.to_thread(call_ctx.run, bound)

        return dep(**kwargs) if kwargs else dep()

    def _begin_teardown(self) -> "tuple[Sequence[tuple[_TeardownCallback, bool]], Sequence[_TeardownEntry]] | None":
        """Claim both teardown stacks once and release user objects outside the scope locks."""
        lock = self._lock
        if lock is None:
            with _LOCK_INIT_GUARDS[(id(self) >> 4) & 63]:
                lock = self._lock
                if lock is None:
                    self._closed = True
            if lock is None:
                values, self._values = self._values, None
                del values
                self._clear_scope_data()
                return None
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
            return None
        return callbacks or (), entries or ()

    def _clear_scope_data(self) -> None:
        """Release the scope data once all callbacks and generators have had access to it."""
        self._attachments = None
        self._response_status = None

    def _close_sync(self, exc: BaseException | None) -> None:
        """Run synchronous teardown, collecting failures across both stacks."""
        stacks = self._begin_teardown()
        if stacks is None:
            return
        callbacks, entries = stacks
        errors: list[BaseException] = []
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
            if entry.context is not None:
                step_err = entry.context.run(_step_sync_teardown, entry.generator, exc)
            else:
                step_err = _step_sync_teardown(entry.generator, exc)
            if step_err is not None and step_err is not exc:
                errors.append(step_err)

        self._clear_scope_data()
        _raise_teardown_errors(errors)

    async def _close_async(self, exc: BaseException | None) -> None:
        """Finish both teardown stacks before propagating cancellation and errors."""
        stacks = self._begin_teardown()
        if stacks is None:
            return
        callbacks, entries = stacks
        errors: list[BaseException] = []
        deferred_cancel: asyncio.CancelledError | None = None
        for callback, _ in reversed(callbacks):
            step_err, cancel_err = await _await_shielded(_step_async_callback(callback, self, exc))
            if cancel_err is not None and deferred_cancel is None:
                deferred_cancel = cancel_err
            if step_err is not None and step_err is not exc:
                errors.append(step_err)

        for entry in reversed(entries):
            if entry.is_async:
                step_err, cancel_err = await _await_shielded(_step_async_teardown(entry.generator, exc))
                if cancel_err is not None and deferred_cancel is None:
                    deferred_cancel = cancel_err
            elif entry.sync_to_thread and entry.context is not None:
                step_err, cancel_err = await _await_shielded(
                    asyncio.to_thread(
                        entry.context.run,
                        _step_sync_teardown,
                        entry.generator,
                        exc,
                    )
                )
                if cancel_err is not None and deferred_cancel is None:
                    deferred_cancel = cancel_err
            elif entry.context is not None:
                step_err = entry.context.run(_step_sync_teardown, entry.generator, exc)
            else:
                step_err = _step_sync_teardown(entry.generator, exc)

            if step_err is not None and step_err is not exc:
                errors.append(step_err)

        if deferred_cancel is not None and not isinstance(exc, asyncio.CancelledError):
            errors.append(deferred_cancel)

        self._clear_scope_data()
        _raise_teardown_errors(errors)


_LOCK_INIT_GUARDS: Final[tuple[threading.Lock, ...]] = tuple(threading.Lock() for _ in range(64))
_SINGLE_REQUEST_SCOPES: Final[frozenset[str]] = frozenset({"request", "handler"})
_EMPTY_FROZEN_SEEDS: Final[frozenset[DependencyKey]] = frozenset()
_CELL_UNSET: Final[int] = 0
_CELL_RESOLVING: Final[int] = 1
_CELL_READY: Final[int] = 2
_EMPTY_SEEDS_MAP: Final[dict[DependencyKey, Any]] = {}
_EMPTY_SEEDS_VIEW: Final[MappingProxyType[DependencyKey, Any]] = MappingProxyType(_EMPTY_SEEDS_MAP)
_EMPTY_PARAMS: "Final[Mapping[ParamKey, Any]]" = MappingProxyType({})


class _InFlightFuture:
    """Lightweight sentinel tracking an in-flight async solve inside a single-request DI scope."""

    __slots__ = ("future", "waiters")

    def __init__(self) -> None:
        self.future: asyncio.Future[Any] | None = None
        self.waiters: int = 0


class _TeardownEntry(msgspec.Struct, frozen=True):
    """Immutable descriptor for one entered sync or async generator in a LIFO teardown stack."""

    generator: Any
    """Active sync or async generator object."""
    is_async: bool
    """True for an async generator, False for a synchronous generator."""
    sync_to_thread: bool = False
    """True when the synchronous generator was entered on a worker thread."""
    context: contextvars.Context | None = None
    """Optional copied ``contextvars.Context`` captured for threaded teardown."""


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
        """Initialize an empty provider cell protected by a threading lock and per-loop async locks."""
        self._lock: threading.Lock = threading.Lock()
        self._cond: threading.Condition = threading.Condition(self._lock)
        self._state: int = _CELL_UNSET
        self._value: Any = None
        self._loop_locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
            weakref.WeakKeyDictionary()
        )
        self._async_waiters: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = []

    def get_or_init_sync(self, factory: Callable[[], Any]) -> Any:
        """Return the cached value or synchronize initialization across concurrent threads."""
        with self._cond:
            while self._state == _CELL_RESOLVING:
                self._cond.wait()
            if self._state == _CELL_READY:
                return self._value
            self._state = _CELL_RESOLVING

        try:
            value = factory()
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

    async def get_or_init_async(self, factory: Callable[[], Any]) -> Any:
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
                value = await factory()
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
        """Remove and return all pending cross-loop async waiters while holding ``_cond``."""
        if not self._async_waiters:
            return []
        waiters = self._async_waiters[:]
        self._async_waiters.clear()
        return waiters

    @staticmethod
    def _signal_async_waiters(waiters: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]]) -> None:
        """Wake cross-loop async waiters safely on their respective event loops."""
        for waiter_loop, waiter_event in waiters:
            with contextlib.suppress(RuntimeError):
                waiter_loop.call_soon_threadsafe(waiter_event.set)


def _infer_scope(registry: DIRegistry, scope: str | None, parent: DIContext | None) -> str:
    """Resolve an explicit scope or infer the outermost or next narrower child scope."""
    if scope is not None:
        return scope
    if parent is None:
        return registry.scopes[0]
    parent_idx = registry._scope_indices.get(parent._scope)
    if parent_idx is None:
        msg = f"Unknown parent scope {parent._scope!r}; valid scopes: {registry.scopes!r}"
        raise ScopeMismatchError(msg)
    next_idx = parent_idx + 1
    if next_idx >= len(registry.scopes):
        msg = f"No narrower scope exists after {parent._scope!r} in scopes {registry.scopes!r}"
        raise ScopeMismatchError(msg)
    return registry.scopes[next_idx]


def _raise_teardown_errors(errors: list[BaseException]) -> None:
    """Raise a single error unwrapped or combine multiple teardown errors into an ExceptionGroup."""
    if not errors:
        return
    if len(errors) == 1:
        raise errors[0]
    if all(isinstance(err, Exception) for err in errors):
        exc_list: list[Exception] = [err for err in errors if isinstance(err, Exception)]
        raise ExceptionGroup("Errors occurred during DIContext teardown", exc_list)
    raise BaseExceptionGroup("Errors occurred during DIContext teardown", errors)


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


def _resolve_seed_fast(
    registry: DIRegistry,
    scope_index: int,
    seed_key: DependencyKey,
    mode: int,
    fallback: Any,
    parent: DIContext | None,
    seeds: Mapping[DependencyKey, Any] | None,
) -> tuple[bool, Any]:
    """Resolve one seed parameter against its owning scope or apply its configured fallback."""
    seed_plan = registry.get_plan(seed_key)
    if seed_plan.scope_index > scope_index:
        msg = (
            f"Dependency {format_dependency_key(seed_key)} belongs to narrower scope {seed_plan.provider.scope!r} "
            f"and cannot be resolved in scope index {scope_index}"
        )
        raise ScopeMismatchError(msg)
    if seed_plan.scope_index < scope_index:
        if parent is None:
            msg = (
                f"Dependency {format_dependency_key(seed_key)} requires outer scope "
                f"{seed_plan.provider.scope!r} which is not entered"
            )
            raise ScopeMismatchError(msg)
        owner = parent._find_scope_owner(seed_plan.scope_index, seed_key)
        if seed_key in owner._seeds:
            return True, owner._seeds[seed_key]
        target_scope_name = owner._scope
    else:
        if seeds is not None and seed_key in seeds:
            return True, seeds[seed_key]
        target_scope_name = seed_plan.provider.scope

    if mode == 1:
        return True, fallback
    if mode == 2:
        return False, None
    raise MissingSeedError(seed_key, scope=target_scope_name)


def _enter_sync_generator(
    key: DependencyKey,
    fn: Callable[..., Any],
    kwargs: dict[str, Any] | None,
) -> tuple[Generator[Any, Any, Any], Any]:
    """Instantiate and advance a sync generator provider to its first yielded value."""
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
    """Collect a synchronous cleanup failure without interrupting remaining callbacks."""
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
    """Run one callback, awaiting its result when needed and returning any failure."""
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
    """Resume or throw into a sync generator during LIFO teardown, returning any raised exception."""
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
    """Resume or athrow into an async generator during LIFO teardown, returning any raised exception."""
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
