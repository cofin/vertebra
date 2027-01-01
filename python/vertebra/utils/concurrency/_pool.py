"""Utilities for async/sync interoperability, loop-sharded resources, and free-threaded sync pools."""

import asyncio
import concurrent.futures
import contextlib
import contextvars
import functools
import logging
import os
import threading
import weakref
from collections.abc import Awaitable, Callable, Coroutine
from typing import TYPE_CHECKING, Any, ClassVar

from vertebra.utils.concurrency._loops import create_event_loop, is_free_threaded
from vertebra.utils.concurrency._portal import PortalProvider

if TYPE_CHECKING:
    from types import TracebackType

__all__ = (
    "AsyncLoopShardedResource",
    "CapacityLimiter",
    "SyncLoopShardedResource",
    "SyncPool",
    "async_",
    "is_free_threaded",
    "run_",
    "run_sync",
)

logger = logging.getLogger(__name__)
_FORK_EPOCH: int = 0


def _bump_fork_epoch() -> None:
    """Increment the process fork epoch in child processes after POSIX fork."""
    global _FORK_EPOCH
    _FORK_EPOCH += 1


_register_at_fork = getattr(os, "register_at_fork", None)
if callable(_register_at_fork):
    _register_at_fork(after_in_child=_bump_fork_epoch)


class SyncLoopShardedResource[T]:
    """Lazily construct and cache one loop-affine synchronous resource instance per asyncio event loop."""

    __slots__ = ("_by_loop", "_factory", "_lock")

    def __init__(self, factory: Callable[[], T]) -> None:
        self._factory = factory
        self._by_loop: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, T] = weakref.WeakKeyDictionary()
        self._lock = threading.Lock()

    @property
    def shard_count(self) -> int:
        """Return the number of active event-loop shards holding an initialized resource."""
        with self._lock:
            return len(self._by_loop)

    def get(self, loop: asyncio.AbstractEventLoop | None = None) -> T:
        """Return the resource bound to the current or specified event loop, creating it synchronously if needed."""
        target_loop = loop or asyncio.get_running_loop()
        with self._lock:
            existing = self._by_loop.get(target_loop)
            if existing is None:
                existing = self._factory()
                self._by_loop[target_loop] = existing
            return existing

    def clear(self) -> None:
        """Remove all cached loop shards."""
        with self._lock:
            self._by_loop.clear()


class AsyncLoopShardedResource[T]:
    """Lazily construct and cache one loop-affine asynchronous resource instance per asyncio event loop."""

    __slots__ = ("_async_factory", "_by_loop", "_init_locks", "_lock")

    def __init__(self, factory: Callable[[], Awaitable[T]]) -> None:
        self._async_factory = factory
        self._by_loop: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, T] = weakref.WeakKeyDictionary()
        self._init_locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
            weakref.WeakKeyDictionary()
        )
        self._lock = threading.Lock()

    @property
    def shard_count(self) -> int:
        """Return the number of active event-loop shards holding an initialized resource."""
        with self._lock:
            return len(self._by_loop)

    async def get(self, loop: asyncio.AbstractEventLoop | None = None) -> T:
        """Return the resource bound to the current or specified event loop, awaiting factory at most once per loop."""
        target_loop = loop or asyncio.get_running_loop()
        with self._lock:
            existing = self._by_loop.get(target_loop)
            if existing is not None:
                return existing
            init_lock = self._init_locks.get(target_loop)
            if init_lock is None:
                init_lock = asyncio.Lock()
                self._init_locks[target_loop] = init_lock
        async with init_lock:
            with self._lock:
                existing = self._by_loop.get(target_loop)
                if existing is not None:
                    return existing
            created = await self._async_factory()
            with self._lock:
                self._by_loop[target_loop] = created
            return created

    def clear(self) -> None:
        """Remove all cached loop shards."""
        with self._lock:
            self._by_loop.clear()
            self._init_locks.clear()


class SyncPool:
    """Dedicated worker pool for executing synchronous callables in parallel on Python 3.12+/3.14t."""

    _default_instance: "ClassVar[SyncPool | None]" = None
    _default_lock: ClassVar[threading.Lock] = threading.Lock()

    __slots__ = (
        "_executor_lock",
        "_executor_state",
        "_loop_queues",
        "_loop_queues_lock",
        "_loop_queues_snapshot",
        "_max_workers",
    )

    def __init__(self, max_workers: int | None = None) -> None:
        cpu_count = os.cpu_count() or 4
        self._max_workers = max(1, max_workers if max_workers is not None else cpu_count * 2)
        self._executor_state: tuple[int, concurrent.futures.ThreadPoolExecutor] | None = None
        self._executor_lock = threading.Lock()
        self._loop_queues: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, _AsyncCompletionQueue] = (
            weakref.WeakKeyDictionary()
        )
        self._loop_queues_lock = threading.Lock()
        self._loop_queues_snapshot: tuple[
            int,
            dict[int, tuple[weakref.ReferenceType[asyncio.AbstractEventLoop], _AsyncCompletionQueue]],
        ] = (-1, {})

    @property
    def max_workers(self) -> int:
        """Return the configured maximum worker thread count."""
        return self._max_workers

    @classmethod
    def default(cls) -> "SyncPool":
        """Return the process-wide default SyncPool."""
        if cls._default_instance is None:
            with cls._default_lock:
                if cls._default_instance is None:
                    cls._default_instance = cls()
        return cls._default_instance

    def submit[**P, R](self, fn: Callable[P, R], *args: P.args, **kwargs: P.kwargs) -> concurrent.futures.Future[R]:
        """Submit a synchronous callable with contextvars propagation."""
        executor = self._ensure_executor()
        ctx = contextvars.copy_context()

        def _invoke() -> R:
            return ctx.run(fn, *args, **kwargs)

        return executor.submit(_invoke)

    async def submit_async[**P, R](self, fn: Callable[P, R], *args: P.args, **kwargs: P.kwargs) -> R:
        """Execute a synchronous callable on the pool and await its completion via coalesced loop wakeups."""
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[R] = loop.create_future()
        queue = self._get_loop_queue(loop)
        executor = self._ensure_executor()
        ctx = contextvars.copy_context()

        def _invoke() -> None:
            try:
                res = ctx.run(fn, *args, **kwargs)
            except BaseException as exc:
                logger.debug("SyncPool task raised exception forwarded to future", exc_info=True)
                queue.complete(fut, None, exc)
            else:
                queue.complete(fut, res, None)

        executor.submit(_invoke)
        return await fut

    def shutdown(self, *, wait: bool = True) -> None:
        """Shut down the underlying thread pool executor."""
        with self._executor_lock:
            state = self._executor_state
            self._executor_state = None
        if state is not None:
            with contextlib.suppress(RuntimeError, OSError):
                state[1].shutdown(wait=wait)

    def _get_loop_queue(self, loop: asyncio.AbstractEventLoop) -> "_AsyncCompletionQueue":
        epoch = _FORK_EPOCH
        snap_epoch, snap = self._loop_queues_snapshot
        if snap_epoch == epoch:
            entry = snap.get(id(loop))
            if entry is not None and entry[0]() is loop:
                return entry[1]
        with self._loop_queues_lock:
            epoch = _FORK_EPOCH
            if self._loop_queues_snapshot[0] != epoch:
                self._loop_queues.clear()
            queue = self._loop_queues.get(loop)
            if queue is None:
                queue = _AsyncCompletionQueue(loop)
                self._loop_queues[loop] = queue
            new_snap = {
                id(live_loop): (weakref.ref(live_loop), live_queue)
                for live_loop, live_queue in self._loop_queues.items()
            }
            self._loop_queues_snapshot = (epoch, new_snap)
            return queue

    def _ensure_executor(self) -> concurrent.futures.ThreadPoolExecutor:
        state = self._executor_state
        if state is not None and state[0] == _FORK_EPOCH:
            return state[1]
        with self._executor_lock:
            epoch = _FORK_EPOCH
            state = self._executor_state
            if state is None or state[0] != epoch:
                executor = concurrent.futures.ThreadPoolExecutor(
                    max_workers=self._max_workers,
                    thread_name_prefix="vertebra-ft-sync",
                )
                self._executor_state = (epoch, executor)
                return executor
            return state[1]


class CapacityLimiter:
    """Limit the number of concurrent operations using a per-loop asyncio.Semaphore."""

    __slots__ = ("_fallback_semaphore", "_lock", "_semaphores_by_loop", "_snapshot", "_total_tokens")

    def __init__(self, total_tokens: int) -> None:
        """Initialize the capacity limiter."""
        self._total_tokens = total_tokens
        self._lock = threading.Lock()
        self._semaphores_by_loop: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore] = (
            weakref.WeakKeyDictionary()
        )
        self._fallback_semaphore: asyncio.Semaphore | None = None
        self._snapshot: tuple[
            int,
            dict[int, tuple[weakref.ReferenceType[asyncio.AbstractEventLoop], asyncio.Semaphore]],
        ] = (-1, {})

    @property
    def total_tokens(self) -> int:
        """Return the total number of tokens available."""
        return self._total_tokens

    @total_tokens.setter
    def total_tokens(self, value: int) -> None:
        with self._lock:
            self._total_tokens = value
            self._semaphores_by_loop.clear()
            self._fallback_semaphore = None
            self._snapshot = (-1, {})

    async def acquire(self) -> None:
        """Acquire a token from the semaphore bound to the current event loop."""
        await self._semaphore.acquire()

    def release(self) -> None:
        """Release a token back to the semaphore bound to the current event loop."""
        self._semaphore.release()

    async def __aenter__(self) -> None:
        """Enter the async context manager."""
        await self._semaphore.acquire()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> None:
        """Exit the async context manager."""
        _ = (exc_type, exc_val, exc_tb)
        self._semaphore.release()

    @property
    def _semaphore(self) -> asyncio.Semaphore:
        try:
            loop: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        epoch = _FORK_EPOCH
        if loop is not None:
            snap_epoch, snap = self._snapshot
            if snap_epoch == epoch:
                entry = snap.get(id(loop))
                if entry is not None and entry[0]() is loop:
                    return entry[1]

        with self._lock:
            epoch = _FORK_EPOCH
            if self._snapshot[0] != epoch:
                self._semaphores_by_loop.clear()
                self._fallback_semaphore = None

            if loop is None:
                if self._fallback_semaphore is None:
                    self._fallback_semaphore = asyncio.Semaphore(self._total_tokens)
                self._snapshot = (epoch, self._snapshot[1] if self._snapshot[0] == epoch else {})
                return self._fallback_semaphore

            sem = self._semaphores_by_loop.get(loop)
            if sem is None:
                sem = asyncio.Semaphore(self._total_tokens)
                self._semaphores_by_loop[loop] = sem
            new_snap = {
                id(live_loop): (weakref.ref(live_loop), live_sem)
                for live_loop, live_sem in self._semaphores_by_loop.items()
            }
            self._snapshot = (epoch, new_snap)
            return sem


def run_[**ParamSpecT, ReturnT](
    async_function: Callable[ParamSpecT, Coroutine[Any, Any, ReturnT]],
) -> Callable[ParamSpecT, ReturnT]:
    """Convert an async function to a blocking function using the persistent portal when a loop is running."""
    return _RunWrapper(async_function)


def async_[**ParamSpecT, ReturnT](
    function: Callable[ParamSpecT, ReturnT],
    *,
    limiter: CapacityLimiter | None = None,
) -> Callable[ParamSpecT, Awaitable[ReturnT]]:
    """Convert a blocking function to an async one without redundant partial allocations."""
    return _AsyncWrapper(function, limiter)


async def run_sync[*PosArgsT, ReturnT](
    function: Callable[[*PosArgsT], ReturnT],
    *args: *PosArgsT,
    limiter: CapacityLimiter | None = None,
    abandon_on_cancel: bool = True,
) -> ReturnT:
    """Execute a blocking callable off the event loop with optional concurrency limiting.

    When ``abandon_on_cancel`` is ``False``, this waits for the in-flight worker thread
    to finish before releasing ``limiter`` and propagating ``CancelledError``.
    """
    if limiter is not None:
        async with limiter:
            return await _dispatch_to_thread(function, args, abandon_on_cancel=abandon_on_cancel)
    return await _dispatch_to_thread(function, args, abandon_on_cancel=abandon_on_cancel)


class _AsyncCompletionQueue:
    """Per-event-loop completion queue coalescing worker-thread wakeups into a single callback."""

    __slots__ = ("_items", "_lock", "_loop_ref", "_wake_armed")

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop_ref = weakref.ref(loop)
        self._items: list[tuple[asyncio.Future[Any], Any, BaseException | None]] = []
        self._lock = threading.Lock()
        self._wake_armed = False

    def complete(self, fut: asyncio.Future[Any], value: Any, exc: BaseException | None) -> None:
        """Append a completed future outcome and schedule a loop drain if none is currently armed."""
        should_wake = False
        with self._lock:
            self._items.append((fut, value, exc))
            if not self._wake_armed:
                self._wake_armed = True
                should_wake = True
        if should_wake:
            loop = self._loop_ref()
            if loop is not None and not loop.is_closed():
                with contextlib.suppress(RuntimeError):
                    loop.call_soon_threadsafe(self.drain)

    def drain(self) -> None:
        """Resolve all queued futures on the owning event loop thread."""
        try:
            while True:
                with self._lock:
                    if not self._items:
                        self._wake_armed = False
                        return
                    batch = self._items
                    self._items = []
                for fut, value, exc in batch:
                    if fut.done():
                        continue
                    if exc is not None:
                        if isinstance(exc, StopIteration):
                            translated = RuntimeError("StopIteration raised in SyncPool worker")
                            translated.__cause__ = exc
                            fut.set_exception(translated)
                        else:
                            fut.set_exception(exc)
                    else:
                        fut.set_result(value)
        finally:
            reschedule = False
            with self._lock:
                if self._items:
                    self._wake_armed = True
                    reschedule = True
                else:
                    self._wake_armed = False
            if reschedule:
                loop = self._loop_ref()
                if loop is not None and not loop.is_closed():
                    with contextlib.suppress(RuntimeError):
                        loop.call_soon_threadsafe(self.drain)


class _RunWrapper[**ParamSpecT, ReturnT]:
    __slots__ = ("__dict__", "_function")

    def __init__(self, async_function: Callable[ParamSpecT, Coroutine[Any, Any, ReturnT]]) -> None:
        self._function = async_function
        functools.update_wrapper(self, async_function)

    def __call__(self, *args: ParamSpecT.args, **kwargs: ParamSpecT.kwargs) -> ReturnT:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        if loop is not None and loop.is_running():
            return PortalProvider.default().call(self._function, *args, **kwargs)

        return asyncio.run(self._function(*args, **kwargs), loop_factory=create_event_loop)


class _AsyncWrapper[**ParamSpecT, ReturnT]:
    __slots__ = ("__dict__", "_function", "_limiter")

    def __init__(self, function: Callable[ParamSpecT, ReturnT], limiter: CapacityLimiter | None) -> None:
        self._function = function
        self._limiter = limiter
        functools.update_wrapper(self, function)

    async def __call__(self, *args: ParamSpecT.args, **kwargs: ParamSpecT.kwargs) -> ReturnT:
        if self._limiter is not None:
            async with self._limiter:
                return await _dispatch_to_thread(self._function, args, kwargs=kwargs, abandon_on_cancel=True)
        return await _dispatch_to_thread(self._function, args, kwargs=kwargs, abandon_on_cancel=True)


async def _dispatch_to_thread[ReturnT](
    function: Callable[..., ReturnT],
    args: tuple[Any, ...],
    *,
    kwargs: dict[str, Any] | None = None,
    abandon_on_cancel: bool,
) -> ReturnT:
    call_kwargs = kwargs or {}
    coro = (
        SyncPool.default().submit_async(function, *args, **call_kwargs)
        if is_free_threaded()
        else asyncio.to_thread(function, *args, **call_kwargs)
    )
    if abandon_on_cancel:
        return await coro
    task: asyncio.Task[ReturnT] = asyncio.ensure_future(coro)
    cancelled: asyncio.CancelledError | None = None
    while True:
        try:
            result = await asyncio.shield(task)
        except asyncio.CancelledError as exc:
            cancelled = exc
            if task.done():
                if not task.cancelled():
                    task.exception()
                raise
        else:
            if cancelled is not None:
                raise cancelled
            return result
