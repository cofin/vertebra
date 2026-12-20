"""Shared test support utilities and protocol conformance helpers."""

import inspect
from collections.abc import AsyncIterator, Awaitable, Callable, Generator, Sequence
from contextlib import AbstractAsyncContextManager, AbstractContextManager, asynccontextmanager
from typing import Any, Generic, Literal, Protocol, cast

__all__ = (
    "CountingAwaitable",
    "assert_conforms_protocol",
    "enter_context",
    "settle",
)


async def settle[T](mode: Literal["sync", "async"], value: T | Awaitable[T]) -> T:
    """Resolve a sync value or await an async value, asserting strict mode parity.

    Args:
        mode: Execution mode, either ``"sync"`` or ``"async"``.
        value: Synchronous value or awaitable matching ``mode``.

    Returns:
        The resolved value.

    Raises:
        AssertionError: If ``mode`` is invalid or ``inspect.isawaitable(value)``
            does not match ``mode == "async"``.
    """
    is_awaitable = inspect.isawaitable(value)
    if mode == "async":
        if not is_awaitable:
            msg = f"Expected awaitable for mode='async', got {type(value).__name__}"
            raise AssertionError(msg)
        return await cast("Awaitable[T]", value)
    if is_awaitable:
        if inspect.iscoroutine(value):
            value.close()
        msg = f"Expected non-awaitable for mode='sync', got {type(value).__name__}"
        raise AssertionError(msg)
    return cast("T", value)


@asynccontextmanager
async def _enter_context_impl[T](
    mode: Literal["sync", "async"],
    cm: AbstractContextManager[T] | AbstractAsyncContextManager[T],
) -> AsyncIterator[T]:
    """Internal async generator backing ``enter_context``."""
    if mode == "async":
        has_async_cm = callable(getattr(cm, "__aenter__", None)) and callable(getattr(cm, "__aexit__", None))
        if not has_async_cm:
            msg = f"Expected async context manager for mode='async', got {type(cm).__name__}"
            raise AssertionError(msg)
        async with cast("AbstractAsyncContextManager[T]", cm) as value:
            yield value
        return
    has_sync_cm = callable(getattr(cm, "__enter__", None)) and callable(getattr(cm, "__exit__", None))
    if not has_sync_cm:
        msg = f"Expected sync context manager for mode='sync', got {type(cm).__name__}"
        raise AssertionError(msg)
    with cast("AbstractContextManager[T]", cm) as value:
        yield value


def enter_context[T](
    mode: Literal["sync", "async"],
    cm: AbstractContextManager[T] | AbstractAsyncContextManager[T],
) -> AbstractAsyncContextManager[T]:
    """Wrap a sync or async context manager as an async context manager with strict mode checks.

    Args:
        mode: Execution mode, either ``"sync"`` or ``"async"``.
        cm: Context manager matching ``mode``.

    Returns:
        An async context manager yielding the entered resource and propagating
        body and cleanup exceptions without dropping ``__notes__``.
    """
    return _enter_context_impl(mode, cm)


def _collect_protocol_members(protocol: type[Any]) -> tuple[dict[str, Any], set[str]]:
    """Collect public protocol attributes and annotated field names across ``protocol.__mro__``."""
    members: dict[str, Any] = {}
    annotated_attrs: set[str] = set()
    for base in protocol.__mro__:
        if base in {object, Generic, Protocol} or base.__module__ == "typing":
            continue
        for name, value in base.__dict__.items():
            if not name.startswith("_") and name not in members:
                members[name] = value
        annotations = inspect.get_annotations(base)
        for name in annotations:
            if not name.startswith("_") and name not in members:
                annotated_attrs.add(name)
    return members, annotated_attrs


def assert_conforms_protocol(
    instance: object,
    protocol: type[Any],
    *,
    required_attrs: Sequence[str] = (),
) -> None:
    """Assert that ``instance`` conforms structurally and by sync/async kind to ``protocol``.

    Args:
        instance: Concrete test double or object to validate.
        protocol: Target ``typing.Protocol`` class (runtime-checkable or static).
        required_attrs: Additional attribute names that must exist on ``instance``.

    Raises:
        AssertionError: If ``instance`` fails runtime-checkable ``isinstance``,
            lacks a required public attribute/property/method, or mismatches
            coroutine vs synchronous callable kind.
    """
    if getattr(protocol, "_is_runtime_protocol", False) and not isinstance(instance, protocol):
        msg = f"{type(instance).__name__} does not satisfy runtime-checkable protocol {protocol.__name__}"
        raise AssertionError(msg)

    members, annotated_attrs = _collect_protocol_members(protocol)

    for attr_name in sorted(annotated_attrs):
        if not hasattr(instance, attr_name):
            msg = (
                f"{type(instance).__name__} is missing protocol attribute {attr_name!r} required by {protocol.__name__}"
            )
            raise AssertionError(msg)

    for name, proto_member in members.items():
        if not hasattr(instance, name):
            msg = f"{type(instance).__name__} is missing protocol member {name!r} required by {protocol.__name__}"
            raise AssertionError(msg)
        if isinstance(proto_member, property):
            continue
        proto_func = proto_member.__func__ if isinstance(proto_member, (staticmethod, classmethod)) else proto_member
        if not callable(proto_func):
            continue
        impl_attr = getattr(instance, name)
        if not callable(impl_attr):
            msg = f"{type(instance).__name__}.{name} must be callable for protocol {protocol.__name__}"
            raise AssertionError(msg)
        proto_is_coro = inspect.iscoroutinefunction(proto_func)
        impl_is_coro = inspect.iscoroutinefunction(impl_attr)
        if proto_is_coro and not impl_is_coro:
            msg = f"{type(instance).__name__}.{name} must be async (coroutine) for protocol {protocol.__name__}"
            raise AssertionError(msg)
        if not proto_is_coro and impl_is_coro:
            msg = f"{type(instance).__name__}.{name} must be sync (non-coroutine) for protocol {protocol.__name__}"
            raise AssertionError(msg)
        if inspect.isasyncgenfunction(proto_func) and not inspect.isasyncgenfunction(impl_attr):
            msg = f"{type(instance).__name__}.{name} must be an async generator for protocol {protocol.__name__}"
            raise AssertionError(msg)

    for attr_name in required_attrs:
        if not hasattr(instance, attr_name):
            msg = f"{type(instance).__name__} is missing required attribute {attr_name!r} for {protocol.__name__}"
            raise AssertionError(msg)


class CountingAwaitable:
    """Awaitable wrapper tracking await counts and optional start/end hooks."""

    def __init__(
        self,
        inner: "Awaitable[Any]",
        counter: list[int] | None = None,
        *,
        on_start: "Callable[[], None] | None" = None,
        on_end: "Callable[[], None] | None" = None,
    ) -> None:
        self._inner = inner
        self._counter = counter
        self._on_start = on_start
        self._on_end = on_end
        self.await_count = 0

    def __await__(self) -> "Generator[Any, None, Any]":
        """Increment counters and delegate to the wrapped awaitable."""
        if self._on_end is not None:
            return self._await_with_hooks()
        self.await_count += 1
        if self._counter is not None:
            self._counter[0] += 1
        if self._on_start is not None:
            self._on_start()
        return self._inner.__await__()

    def _await_with_hooks(self) -> "Generator[Any, None, Any]":
        self.await_count += 1
        if self._counter is not None:
            self._counter[0] += 1
        if self._on_start is not None:
            self._on_start()
        try:
            return (yield from self._inner.__await__())
        finally:
            if self._on_end is not None:
                self._on_end()
