"""Runtime DI v3 context with fast sync resolution, free-threaded safety, and LIFO teardown."""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import functools
import threading
import weakref
from collections.abc import AsyncGenerator, Callable, Generator, Mapping, Sequence
from types import MappingProxyType
from typing import Any, Final

import msgspec

from vertebra.framework.di._core import DependencyKey, DIError, DIRegistrationError, DIScopeError
from vertebra.framework.di._registry import DIRegistry, ProviderPlan
from vertebra.framework.params import ParamKey

__all__ = ("DIContext",)

_CELL_UNSET: Final[int] = 0
_CELL_RESOLVING: Final[int] = 1
_CELL_READY: Final[int] = 2
_MISSING: Final[object] = object()
_EMPTY_SEEDS_MAP: Final[dict[DependencyKey, Any]] = {}
_EMPTY_SEEDS_VIEW: Final[MappingProxyType[DependencyKey, Any]] = MappingProxyType(_EMPTY_SEEDS_MAP)
_EMPTY_PARAMS: Final[Mapping[ParamKey, Any]] = MappingProxyType({})


class _TeardownEntry(msgspec.Struct, frozen=True, gc=False):
    """Immutable descriptor for one entered sync or async generator in a LIFO teardown stack."""

    generator: Any
    is_async: bool
    sync_to_thread: bool = False
    context: contextvars.Context | None = None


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


class DIContext:
    """Scoped runtime container resolving compiled ``DIRegistry`` plans with LIFO generator teardown."""

    __slots__ = (
        "_cells",
        "_closed",
        "_lock",
        "_parent",
        "_registry",
        "_request_params",
        "_scope",
        "_scope_index",
        "_seeds",
        "_seeds_view",
        "_teardown",
    )

    def __init__(
        self,
        registry: DIRegistry,
        scope: str,
        *,
        parent: DIContext | None = None,
        seeds: Mapping[DependencyKey, Any] | None = None,
        request_params: Mapping[ParamKey, Any] | None = None,
        scope_index: int | None = None,
    ) -> None:
        """Initialize a scoped runtime context backed by a frozen ``DIRegistry``."""
        if not registry.is_frozen:
            msg = "DIRegistry must be frozen before creating a DIContext"
            raise DIRegistrationError(msg)
        if parent is not None and parent._closed:
            msg = f"Cannot create child scope {scope!r} from closed parent scope {parent._scope!r}"
            raise DIScopeError(msg)

        seed_dict: dict[DependencyKey, Any] = dict(seeds) if seeds else _EMPTY_SEEDS_MAP
        if scope_index is None:
            resolved_index = registry.validate_scope(
                scope,
                parent_scope=parent._scope if parent is not None else None,
                seed_keys=seed_dict.keys() if seed_dict else (),
            )
        else:
            resolved_index = scope_index

        self._registry: DIRegistry = registry
        self._scope: str = scope
        self._scope_index: int = resolved_index
        self._parent: DIContext | None = parent
        self._seeds: dict[DependencyKey, Any] = seed_dict
        self._seeds_view: MappingProxyType[DependencyKey, Any] = (
            MappingProxyType(seed_dict) if seed_dict is not _EMPTY_SEEDS_MAP else _EMPTY_SEEDS_VIEW
        )
        self._request_params: Mapping[ParamKey, Any] = request_params if request_params is not None else _EMPTY_PARAMS
        self._lock: threading.Lock = threading.Lock()
        self._cells: dict[DependencyKey, _ProviderCell] = {}
        self._teardown: list[_TeardownEntry] = []
        self._closed: bool = False

    @property
    def scope(self) -> str:
        """Return the scope name owned by this context."""
        return self._scope

    @property
    def scope_index(self) -> int:
        """Return the numeric index of this context's scope in the registry scope chain."""
        return self._scope_index

    @property
    def registry(self) -> DIRegistry:
        """Return the frozen ``DIRegistry`` currently bound to this context."""
        return self._registry

    @property
    def parent(self) -> DIContext | None:
        """Return the enclosing parent context, or ``None`` for root scopes."""
        return self._parent

    @property
    def seeds(self) -> MappingProxyType[DependencyKey, Any]:
        """Return a read-only view of seeds supplied directly to this context."""
        return self._seeds_view

    @staticmethod
    def solve_sync_fast(
        registry: DIRegistry,
        scope_index: int,
        key: DependencyKey,
        *,
        parent: DIContext | None = None,
        seeds: Mapping[DependencyKey, Any] | None = None,
        request_params: Mapping[ParamKey, Any] | None = None,
        local_cache: dict[DependencyKey, Any] | None = None,
    ) -> Any:
        """Resolve a pure-sync, generator-free dependency subgraph without allocating a ``DIContext``."""
        plan = registry.get_plan(key)
        if plan.scope_index > scope_index:
            msg = (
                f"Dependency {_format_key(key)} belongs to narrower scope {plan.provider.scope!r} "
                f"and cannot be resolved in scope index {scope_index}"
            )
            raise DIScopeError(msg)

        if plan.scope_index < scope_index:
            if parent is None:
                msg = f"Dependency {_format_key(key)} requires outer scope {plan.provider.scope!r} which is not entered"
                raise DIScopeError(msg)
            return parent.solve_sync(key)

        provider = plan.provider
        if provider.is_seed:
            if seeds is not None and key in seeds:
                return seeds[key]
            msg = f"Seed {_format_key(key)} was not provided for scope {provider.scope!r}"
            raise DIScopeError(msg)

        if plan.is_subgraph_async:
            msg = f"Cannot resolve async dependency {_format_key(key)} synchronously"
            raise DIScopeError(msg)
        if provider.is_generator or provider.is_async_generator:
            msg = f"Cannot resolve generator dependency {_format_key(key)} via solve_sync_fast"
            raise DIScopeError(msg)

        if provider.use_cache and local_cache is not None and key in local_cache:
            return local_cache[key]

        dep = provider.dependency
        if dep is None:
            msg = f"Provider {_format_key(key)} has no callable dependency"
            raise DIError(msg)

        if not (plan.dep_params or plan.seed_params or plan.request_params or plan.default_params):
            result = dep()
        else:
            cache = local_cache if local_cache is not None else ({} if plan.dep_params else None)
            kwargs: dict[str, Any] = {}
            for param_name, default_val in plan.default_params:
                kwargs[param_name] = default_val
            if plan.seed_specs:
                for param_name, seed_key, mode, fallback in plan.seed_specs:
                    include_seed, resolved_seed = _resolve_seed_fast(
                        registry,
                        scope_index,
                        seed_key,
                        mode,
                        fallback,
                        parent=parent,
                        seeds=seeds,
                    )
                    if include_seed:
                        kwargs[param_name] = resolved_seed
            else:
                for param_name, seed_key in plan.seed_params:
                    kwargs[param_name] = DIContext.solve_sync_fast(
                        registry,
                        scope_index,
                        seed_key,
                        parent=parent,
                        seeds=seeds,
                        request_params=request_params,
                        local_cache=cache,
                    )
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
                            f"{_format_key(key)} parameter {decl.param_name!r}"
                        )
                        raise DIScopeError(msg)
            result = dep(**kwargs)

        if provider.use_cache and local_cache is not None:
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

    def rebind_registry(self, registry: DIRegistry) -> None:
        """Rebind this context to a compatible frozen registry while preserving cache and teardowns."""
        if self._closed:
            msg = f"Cannot rebind registry on closed DIContext for scope {self._scope!r}"
            raise DIScopeError(msg)
        if not registry.is_frozen:
            msg = "DIRegistry must be frozen before rebinding a DIContext"
            raise DIRegistrationError(msg)

        with self._lock:
            if self._closed:
                msg = f"Cannot rebind registry on closed DIContext for scope {self._scope!r}"
                raise DIScopeError(msg)
            registry.check_divergence(self._registry, shared_scopes=(self._scope,))
            new_scope_index = registry.validate_scope(
                self._scope,
                parent_scope=self._parent._scope if self._parent is not None else None,
            )
            self._registry = registry
            self._scope_index = new_scope_index

    def solve_sync(self, key: DependencyKey) -> Any:
        """Resolve ``key`` synchronously within this context or its owning enclosing scope."""
        if self._closed:
            msg = f"Cannot resolve dependency {_format_key(key)} in closed DIContext for scope {self._scope!r}"
            raise DIScopeError(msg)
        registry = self._registry
        plan = registry.get_plan(key)
        return self._resolve_plan_sync(plan, registry)

    async def solve(self, key: DependencyKey) -> Any:
        """Resolve ``key`` asynchronously within this context or its owning enclosing scope."""
        if self._closed:
            msg = f"Cannot resolve dependency {_format_key(key)} in closed DIContext for scope {self._scope!r}"
            raise DIScopeError(msg)
        registry = self._registry
        plan = registry.get_plan(key)
        return await self._resolve_plan_async(plan, registry)

    async def solve_many(self, keys: Sequence[DependencyKey]) -> tuple[Any, ...]:
        """Resolve a sequence of dependency keys asynchronously in deterministic order."""
        if self._closed:
            msg = f"Cannot resolve dependencies in closed DIContext for scope {self._scope!r}"
            raise DIScopeError(msg)
        results: list[Any] = []
        for key in keys:
            results.append(await self.solve(key))
        return tuple(results)

    def close(self, exc: BaseException | None = None) -> None:
        """Close this context synchronously and unwind entered sync generators in LIFO order."""
        self._close_sync(exc)

    async def aclose(self, exc: BaseException | None = None) -> None:
        """Close this context asynchronously and unwind all entered generators in LIFO order."""
        await self._close_async(exc)

    def __enter__(self) -> DIContext:
        """Enter this context as a synchronous context manager."""
        return self

    def __exit__(self, exc_type: Any, exc: BaseException | None, tb: Any) -> None:
        """Exit this context synchronously and unwind entered generators.

        The body exception always propagates to the caller. A generator that
        catches ``exc`` hides it from generators entered earlier in this scope
        only; it never turns a failed body into a completed one.
        """
        self._close_sync(exc)

    async def __aenter__(self) -> DIContext:
        """Enter this context as an asynchronous context manager."""
        return self

    async def __aexit__(self, exc_type: Any, exc: BaseException | None, tb: Any) -> None:
        """Exit this context asynchronously and unwind entered generators.

        The body exception always propagates to the caller. A generator that
        catches ``exc`` hides it from generators entered earlier in this scope
        only; it never turns a failed body into a completed one.
        """
        await self._close_async(exc)

    def _find_scope_owner(self, target_scope_index: int, key: DependencyKey) -> DIContext:
        """Locate the active context owning ``target_scope_index`` or raise ``DIScopeError``."""
        ctx: DIContext | None = self
        while ctx is not None:
            if ctx._scope_index == target_scope_index:
                if ctx._closed:
                    msg = f"Owning scope {ctx._scope!r} for dependency {_format_key(key)} is closed"
                    raise DIScopeError(msg)
                return ctx
            if ctx._scope_index < target_scope_index:
                break
            ctx = ctx._parent

        msg = (
            f"Scope index {target_scope_index} required for dependency {_format_key(key)} "
            f"is not active in context chain starting at scope {self._scope!r}"
        )
        raise DIScopeError(msg)

    def _lookup_request_param(self, param_key: ParamKey) -> Any:
        """Search this context and its ancestors for a validated request parameter value."""
        ctx: DIContext | None = self
        while ctx is not None:
            if param_key in ctx._request_params:
                return ctx._request_params[param_key]
            ctx = ctx._parent
        return _MISSING

    def _get_or_create_cell(self, key: DependencyKey) -> _ProviderCell:
        """Return or atomically allocate the synchronization cell for ``key`` on this context."""
        with self._lock:
            cell = self._cells.get(key)
            if cell is None:
                cell = _ProviderCell()
                self._cells[key] = cell
            return cell

    def _append_teardown(self, entry: _TeardownEntry) -> None:
        """Append an entered generator teardown entry to this context under its lock."""
        with self._lock:
            self._teardown.append(entry)

    def _resolve_plan_sync(self, plan: ProviderPlan, registry: DIRegistry) -> Any:
        """Resolve a compiled ``ProviderPlan`` synchronously in its owning scope context."""
        owner = self._find_scope_owner(plan.scope_index, plan.key)
        provider = plan.provider

        if provider.is_seed:
            if plan.key in owner._seeds:
                return owner._seeds[plan.key]
            msg = f"Seed {_format_key(plan.key)} was not provided for scope {owner._scope!r}"
            raise DIScopeError(msg)

        if plan.is_subgraph_async:
            msg = f"Cannot resolve async dependency {_format_key(plan.key)} synchronously"
            raise DIScopeError(msg)

        if not provider.use_cache:
            return owner._instantiate_sync(plan, registry)

        cell = owner._get_or_create_cell(plan.key)
        return cell.get_or_init_sync(lambda: owner._instantiate_sync(plan, registry))

    async def _resolve_plan_async(self, plan: ProviderPlan, registry: DIRegistry) -> Any:
        """Resolve a compiled ``ProviderPlan`` asynchronously in its owning scope context."""
        owner = self._find_scope_owner(plan.scope_index, plan.key)
        provider = plan.provider

        if provider.is_seed:
            if plan.key in owner._seeds:
                return owner._seeds[plan.key]
            msg = f"Seed {_format_key(plan.key)} was not provided for scope {owner._scope!r}"
            raise DIScopeError(msg)

        if not provider.use_cache:
            return await owner._instantiate_async(plan, registry)

        cell = owner._get_or_create_cell(plan.key)

        async def _factory() -> Any:
            return await owner._instantiate_async(plan, registry)

        return await cell.get_or_init_async(_factory)

    def _resolve_seed_param(
        self,
        seed_key: DependencyKey,
        registry: DIRegistry,
        mode: int,
        fallback: Any,
    ) -> tuple[bool, Any]:
        """Resolve one seed parameter against its owning scope or apply its configured fallback."""
        seed_plan = registry.get_plan(seed_key)
        owner = self._find_scope_owner(seed_plan.scope_index, seed_key)
        if seed_key in owner._seeds:
            return True, owner._seeds[seed_key]
        if mode == 1:
            return True, fallback
        if mode == 2:
            return False, None
        msg = f"Seed {_format_key(seed_key)} was not provided for scope {owner._scope!r}"
        raise DIScopeError(msg)

    def _build_kwargs_sync(self, plan: ProviderPlan, registry: DIRegistry) -> dict[str, Any]:
        """Collect resolved dependency, seed, request-param, and default kwargs synchronously."""
        kwargs: dict[str, Any] = {}
        for param_name, default_val in plan.default_params:
            kwargs[param_name] = default_val
        if plan.seed_specs:
            for param_name, seed_key, mode, fallback in plan.seed_specs:
                include_seed, resolved_seed = self._resolve_seed_param(seed_key, registry, mode, fallback)
                if include_seed:
                    kwargs[param_name] = resolved_seed
        else:
            for param_name, seed_key in plan.seed_params:
                seed_plan = registry.get_plan(seed_key)
                kwargs[param_name] = self._resolve_plan_sync(seed_plan, registry)
        for param_name, dep_key in plan.dep_params:
            dep_plan = registry.get_plan(dep_key)
            kwargs[param_name] = self._resolve_plan_sync(dep_plan, registry)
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
                    f"{_format_key(plan.key)} parameter {decl.param_name!r}"
                )
                raise DIScopeError(msg)
        return kwargs

    async def _build_kwargs_async(self, plan: ProviderPlan, registry: DIRegistry) -> dict[str, Any]:
        """Collect resolved dependency, seed, request-param, and default kwargs asynchronously."""
        kwargs: dict[str, Any] = {}
        for param_name, default_val in plan.default_params:
            kwargs[param_name] = default_val
        if plan.seed_specs:
            for param_name, seed_key, mode, fallback in plan.seed_specs:
                include_seed, resolved_seed = self._resolve_seed_param(seed_key, registry, mode, fallback)
                if include_seed:
                    kwargs[param_name] = resolved_seed
        else:
            for param_name, seed_key in plan.seed_params:
                seed_plan = registry.get_plan(seed_key)
                kwargs[param_name] = await self._resolve_plan_async(seed_plan, registry)
        for param_name, dep_key in plan.dep_params:
            dep_plan = registry.get_plan(dep_key)
            kwargs[param_name] = await self._resolve_plan_async(dep_plan, registry)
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
                    f"{_format_key(plan.key)} parameter {decl.param_name!r}"
                )
                raise DIScopeError(msg)
        return kwargs

    def _instantiate_sync(self, plan: ProviderPlan, registry: DIRegistry) -> Any:
        """Invoke a synchronous provider callable or generator and register any teardown on ``self``."""
        provider = plan.provider
        dep = provider.dependency
        if dep is None:
            msg = f"Provider {_format_key(plan.key)} has no callable dependency"
            raise DIError(msg)

        has_params = bool(plan.dep_params or plan.seed_params or plan.request_params or plan.default_params)
        kwargs = self._build_kwargs_sync(plan, registry) if has_params else None

        if provider.is_generator:
            gen, value = _enter_sync_generator(plan.key, dep, kwargs)
            self._append_teardown(_TeardownEntry(generator=gen, is_async=False))
            return value

        return _invoke_callable(dep, kwargs)

    async def _instantiate_async(self, plan: ProviderPlan, registry: DIRegistry) -> Any:
        """Invoke a sync, async, generator, or threaded provider and register any teardown on ``self``."""
        provider = plan.provider
        dep = provider.dependency
        if dep is None:
            msg = f"Provider {_format_key(plan.key)} has no callable dependency"
            raise DIError(msg)

        has_params = bool(plan.dep_params or plan.seed_params or plan.request_params or plan.default_params)
        kwargs = await self._build_kwargs_async(plan, registry) if has_params else None

        if provider.is_async_generator:
            agen: AsyncGenerator[Any, Any] = _invoke_callable(dep, kwargs)
            try:
                value = await anext(agen)
            except StopAsyncIteration as exc:
                msg = f"Generator provider {_format_key(plan.key)} did not yield a value"
                raise DIError(msg) from exc
            self._append_teardown(_TeardownEntry(generator=agen, is_async=True))
            return value

        if provider.is_async:
            return await _invoke_callable(dep, kwargs)

        if provider.is_generator:
            if provider.sync_to_thread:
                gen_ctx = contextvars.copy_context()
                gen, value = await asyncio.to_thread(gen_ctx.run, _enter_sync_generator, plan.key, dep, kwargs)
                self._append_teardown(
                    _TeardownEntry(
                        generator=gen,
                        is_async=False,
                        sync_to_thread=True,
                        context=gen_ctx,
                    )
                )
                return value

            gen, value = _enter_sync_generator(plan.key, dep, kwargs)
            self._append_teardown(_TeardownEntry(generator=gen, is_async=False))
            return value

        if provider.sync_to_thread:
            call_ctx = contextvars.copy_context()
            bound = functools.partial(dep, **kwargs) if kwargs else dep
            return await asyncio.to_thread(call_ctx.run, bound)

        return _invoke_callable(dep, kwargs)

    def _close_sync(self, exc: BaseException | None) -> None:
        """Unwind entered sync generators in LIFO order, raising any exception a generator substitutes for ``exc``."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            entries = self._teardown[:]
            self._teardown.clear()
            self._cells.clear()

        active_exc: BaseException | None = exc
        for entry in reversed(entries):
            if entry.is_async:
                active_exc = DIScopeError(
                    "Cannot close async generator provider synchronously; use aclose() or async with"
                )
                continue
            if entry.context is not None:
                active_exc = entry.context.run(_step_sync_teardown, entry.generator, active_exc)
            else:
                active_exc = _step_sync_teardown(entry.generator, active_exc)

        if active_exc is not None and active_exc is not exc:
            raise active_exc

    async def _close_async(self, exc: BaseException | None) -> None:
        """Unwind entered generators in LIFO order, raising any exception a generator substitutes for ``exc``."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            entries = self._teardown[:]
            self._teardown.clear()
            self._cells.clear()

        active_exc: BaseException | None = exc
        for entry in reversed(entries):
            if entry.is_async:
                active_exc = await _step_async_teardown(entry.generator, active_exc)
            elif entry.sync_to_thread and entry.context is not None:
                active_exc = await asyncio.to_thread(
                    entry.context.run,
                    _step_sync_teardown,
                    entry.generator,
                    active_exc,
                )
            elif entry.context is not None:
                active_exc = entry.context.run(_step_sync_teardown, entry.generator, active_exc)
            else:
                active_exc = _step_sync_teardown(entry.generator, active_exc)

        if active_exc is not None and active_exc is not exc:
            raise active_exc


def _resolve_seed_fast(
    registry: DIRegistry,
    scope_index: int,
    seed_key: DependencyKey,
    mode: int,
    fallback: Any,
    *,
    parent: DIContext | None,
    seeds: Mapping[DependencyKey, Any] | None,
) -> tuple[bool, Any]:
    """Resolve one seed parameter on the zero-allocation fast path or apply its configured fallback."""
    seed_plan = registry.get_plan(seed_key)
    if seed_plan.scope_index > scope_index:
        msg = (
            f"Dependency {_format_key(seed_key)} belongs to narrower scope {seed_plan.provider.scope!r} "
            f"and cannot be resolved in scope index {scope_index}"
        )
        raise DIScopeError(msg)
    if seed_plan.scope_index < scope_index:
        if parent is None:
            msg = (
                f"Dependency {_format_key(seed_key)} requires outer scope "
                f"{seed_plan.provider.scope!r} which is not entered"
            )
            raise DIScopeError(msg)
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
    msg = f"Seed {_format_key(seed_key)} was not provided for scope {target_scope_name!r}"
    raise DIScopeError(msg)


def _format_key(key: DependencyKey) -> str:
    """Format a dependency key for human-readable diagnostic messages."""
    if isinstance(key, type):
        return f"{key.__module__}.{key.__qualname__}"
    return repr(key)


def _invoke_callable(fn: Callable[..., Any], kwargs: dict[str, Any] | None) -> Any:
    """Invoke ``fn`` directly when ``kwargs`` is empty, or unpack ``kwargs``."""
    if kwargs:
        return fn(**kwargs)
    return fn()


def _enter_sync_generator(
    key: DependencyKey,
    fn: Callable[..., Any],
    kwargs: dict[str, Any] | None,
) -> tuple[Generator[Any, Any, Any], Any]:
    """Instantiate and advance a sync generator provider to its first yielded value."""
    gen: Generator[Any, Any, Any] = _invoke_callable(fn, kwargs)
    try:
        value = next(gen)
    except StopIteration as exc:
        msg = f"Generator provider {_format_key(key)} did not yield a value"
        raise DIError(msg) from exc
    return gen, value


def _step_sync_teardown(
    gen: Generator[Any, Any, Any],
    active_exc: BaseException | None,
) -> BaseException | None:
    """Resume or throw into a sync generator during LIFO teardown, returning the next active exception."""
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
        return err
    with contextlib.suppress(RuntimeError):
        gen.close()
    return DIError("Generator provider yielded more than once")


async def _step_async_teardown(
    agen: AsyncGenerator[Any, Any],
    active_exc: BaseException | None,
) -> BaseException | None:
    """Resume or athrow into an async generator during LIFO teardown, returning the next active exception."""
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
        return err
    with contextlib.suppress(RuntimeError):
        await agen.aclose()
    return DIError("Generator provider yielded more than once")
