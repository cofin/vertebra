"""Dependency-injection task parameter provider for litestar-queues."""

import contextlib
import inspect
import logging
import threading
from typing import TYPE_CHECKING, Any, Final

from vertebra.di import (
    DIContext,
    DIRegistrationError,
    DIRegistry,
    MissingProviderError,
)
from vertebra.di.core import inspect_callable_bindings
from vertebra.utils.weak_cache import WeakIdentityCache, callable_cache_target

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Mapping, Sequence

    from vertebra.di import DependencyKey
    from vertebra.di.core import DependencyBinding

__all__ = ("DITaskDependencyProvider",)

_logger = logging.getLogger(__name__)
_TASK_REQUEST_SEEDS: Final[tuple[str, ...]] = ("task", "record", "context", "task_id")
_TASK_BINDINGS_CACHE: "WeakIdentityCache[str, tuple[DependencyBinding, ...]]" = WeakIdentityCache()


class DITaskDependencyProvider:
    """TaskDependencyProvider entering DIContext scopes per task execution."""

    __slots__ = (
        "_app_di_context",
        "_di_lock",
        "_di_registry",
        "_owned_app_di_contexts",
        "_task_registry",
        "_task_registry_state",
    )

    def __init__(self, di_registry: DIRegistry, *, app_di_context: DIContext | None = None) -> None:
        """Initialize with a DIRegistry and optional parent app-scoped DIContext."""
        self._di_registry: DIRegistry = di_registry
        self._app_di_context: DIContext | None = app_di_context
        self._di_lock: threading.Lock = threading.Lock()
        self._task_registry: DIRegistry | None = None
        self._task_registry_state: tuple[int, bool] | None = None
        self._owned_app_di_contexts: dict[DIRegistry, DIContext] = {}

    @property
    def di_registry(self) -> DIRegistry:
        """Configured DIRegistry."""
        return self._di_registry

    @property
    def app_di_context(self) -> DIContext | None:
        """Externally supplied app-scoped DIContext, if any."""
        return self._app_di_context

    def dependency_parameter_names(self, task: Any) -> frozenset[str]:
        """Return parameter names resolved by this DI provider for a queue task."""
        return frozenset(
            binding.name for binding in _inspect_task_dependency_bindings(task, di_plugins=self._di_registry.di_plugins)
        )

    async def open(self) -> None:
        """Prepare the frozen task registry and lazily initialize an owned app DIContext if needed."""
        task_registry = self._get_task_registry()
        if self._app_di_context is None and "app" in task_registry.scopes:
            self._get_or_create_owned_app_context(task_registry)

    async def close(self) -> None:
        """Close any provider-owned app-scoped DIContext instances in LIFO order."""
        with self._di_lock:
            owned_contexts = list(self._owned_app_di_contexts.values())
            self._owned_app_di_contexts.clear()
        first_exc: BaseException | None = None
        for ctx in reversed(owned_contexts):
            try:
                await ctx.aclose()
            except BaseException as exc:
                _logger.debug("DITaskDependencyProvider context close raised exception", exc_info=True)
                if first_exc is None:
                    first_exc = exc
        if first_exc is not None:
            raise first_exc

    async def __aenter__(self) -> "DITaskDependencyProvider":
        """Enter the provider lifecycle asynchronously."""
        await self.open()
        return self

    async def __aexit__(self, exc_type: Any, exc: BaseException | None, tb: Any) -> None:
        """Exit the provider lifecycle and close owned app-scoped DI contexts."""
        await self.close()

    @contextlib.asynccontextmanager
    async def __call__(self, task: Any, record: Any, context: Any) -> "AsyncGenerator[Mapping[str, Any]]":
        """Enter per-task request and handler DIContext scopes and resolve dependencies."""
        task_registry = self._get_task_registry()
        parent_app_ctx = self._app_di_context
        if parent_app_ctx is None and "app" in task_registry.scopes:
            parent_app_ctx = self._get_or_create_owned_app_context(task_registry)

        seed_values: dict[str, Any] = {"task": task, "record": record, "context": context}
        if hasattr(record, "id"):
            seed_values["task_id"] = str(record.id)
        request_seeds: dict[DependencyKey, Any] = {
            seed_key: seed_value
            for seed_key, seed_value in seed_values.items()
            if (provider := task_registry.providers.get(seed_key)) is not None
            and provider.is_seed
            and provider.scope == "request"
        }

        async with contextlib.AsyncExitStack() as stack:
            if "request" in task_registry.scopes:
                active_ctx = await stack.enter_async_context(
                    DIContext(
                        task_registry,
                        "request",
                        parent=parent_app_ctx,
                        seeds=request_seeds,
                        allow_lazy_seeds=True,
                    )
                )
                if "handler" in task_registry.scopes:
                    active_ctx = await stack.enter_async_context(
                        DIContext(task_registry, "handler", parent=active_ctx, allow_lazy_seeds=True)
                    )
            else:
                innermost_scope = task_registry.scopes[-1]
                if parent_app_ctx is not None and parent_app_ctx.scope == innermost_scope:
                    active_ctx = parent_app_ctx
                else:
                    active_ctx = await stack.enter_async_context(
                        DIContext(task_registry, innermost_scope, parent=parent_app_ctx, allow_lazy_seeds=True)
                    )
            yield await _resolve_task_dependencies(task, task_registry, active_ctx)

    def _get_task_registry(self) -> DIRegistry:
        """Return a cached frozen registry containing request-scope task seeds."""
        registry = self._di_registry
        if registry.is_frozen and all(seed_key in registry.providers for seed_key in _TASK_REQUEST_SEEDS):
            return registry
        state = (len(registry.providers), registry.is_frozen)
        with self._di_lock:
            if self._task_registry is not None and self._task_registry_state == state:
                return self._task_registry
            derived = registry.merge()
            if "request" in derived.scopes:
                for seed_key in _TASK_REQUEST_SEEDS:
                    if seed_key not in derived.providers:
                        derived.register_seed(seed_key, scope="request")
            derived.freeze()
            self._task_registry = derived
            self._task_registry_state = state
            return derived

    def _get_or_create_owned_app_context(self, task_registry: DIRegistry) -> DIContext:
        """Lazily create and cache a provider-owned app-scoped DIContext."""
        with self._di_lock:
            existing = self._owned_app_di_contexts.get(task_registry)
            if existing is not None:
                return existing
            created = DIContext(task_registry, "app", allow_lazy_seeds=True)
            created.__enter__()
            self._owned_app_di_contexts[task_registry] = created
            return created


def _extract_task_callable(task: Any) -> Any:
    """Return the wrapped callable from a litestar-queues Task or mock task."""
    for attr in ("fn", "function", "callable"):
        candidate = getattr(task, attr, None)
        if candidate is not None:
            return candidate
    return None


def _compute_task_dependency_bindings(
    task: Any,
    fn: Any,
    *,
    di_plugins: "Sequence[Any]",
) -> "tuple[DependencyBinding, ...]":
    """Inspect explicit Dependency-marked parameters for ``fn``, rejecting positional-only ones."""
    marked = tuple(
        binding
        for binding in inspect_callable_bindings(fn, di_plugins=di_plugins)
        if not binding.is_variadic and binding.marker is not None
    )
    if not marked:
        return ()
    try:
        signature = inspect.signature(fn)
    except (TypeError, ValueError):
        signature = None
    if signature is not None:
        task_name = getattr(task, "name", getattr(fn, "__name__", repr(fn)))
        for binding in marked:
            param = signature.parameters.get(binding.name)
            if param is not None and param.kind is inspect.Parameter.POSITIONAL_ONLY:
                msg = (
                    f"Task {task_name!r} parameter {binding.name!r} "
                    "cannot use a Dependency marker on a positional-only parameter"
                )
                raise DIRegistrationError(msg)
    return marked


def _inspect_task_dependency_bindings(
    task: Any,
    *,
    di_plugins: "Sequence[Any]",
) -> "tuple[DependencyBinding, ...]":
    """Return cached Dependency-marked parameter bindings for ``task`` when no DI plugins are active."""
    fn = _extract_task_callable(task)
    if fn is None:
        return ()
    if di_plugins:
        return _compute_task_dependency_bindings(task, fn, di_plugins=di_plugins)
    target, tag = callable_cache_target(fn)
    return _TASK_BINDINGS_CACHE.get_or_compute(
        target,
        tag,
        lambda: _compute_task_dependency_bindings(task, fn, di_plugins=()),
    )


async def _resolve_task_dependencies(
    task: Any,
    task_registry: DIRegistry,
    active_ctx: DIContext,
) -> dict[str, Any]:
    """Resolve explicit Dependency-marked parameters for a litestar-queues task callable."""
    bindings = _inspect_task_dependency_bindings(task, di_plugins=task_registry.di_plugins)
    if not bindings:
        return {}
    fn = _extract_task_callable(task)
    deps: dict[str, Any] = {}
    for binding in bindings:
        dep_key = binding.dependency_key
        if dep_key is None:
            if binding.has_default:
                continue
            task_name = getattr(task, "name", getattr(fn, "__name__", repr(fn)))
            msg = (
                f"Task {task_name!r} parameter {binding.name!r} "
                "declares a TypeDependency marker without a concrete type annotation"
            )
            raise DIRegistrationError(msg)
        if dep_key not in task_registry.providers:
            if binding.has_default:
                continue
            raise MissingProviderError(
                dep_key,
                registry_name=task_registry.name,
                known_keys=task_registry.providers,
            )
        deps[binding.name] = await active_ctx.solve(dep_key)
    return deps
