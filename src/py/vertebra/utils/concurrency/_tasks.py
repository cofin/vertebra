"""Native Python 3.12+ asyncio structured concurrency, cancellation, and memory channel primitives."""

import asyncio
import collections
import contextlib
import contextvars
import math
import threading
from collections.abc import AsyncGenerator, Awaitable, Callable, Coroutine
from typing import TYPE_CHECKING, Any, Self

import msgspec

if TYPE_CHECKING:
    from types import TracebackType

__all__ = (
    "BrokenResourceError",
    "CancelScope",
    "ChannelStatistics",
    "ClosedResourceError",
    "EndOfStream",
    "MemoryReceiveStream",
    "MemorySendStream",
    "MoveOnScope",
    "TaskGroup",
    "WouldBlock",
    "checkpoint",
    "create_memory_channel",
    "current_task_id",
    "fail_after",
    "move_on_after",
    "shield_cleanup",
)


class ClosedResourceError(Exception):
    """Raised when performing an operation on a closed local resource or stream."""


class BrokenResourceError(Exception):
    """Raised when the peer end of an in-memory channel has closed."""


class EndOfStream(Exception):
    """Raised when an in-memory receive stream has reached EOF."""


class WouldBlock(Exception):
    """Raised when a non-blocking send or receive cannot complete immediately."""


class ChannelStatistics(msgspec.Struct, frozen=True, gc=False):
    """Point-in-time queue and endpoint counts for an in-memory channel."""

    current_buffer_used: int
    """Number of buffered items currently queued."""

    max_buffer_size: int | float
    """Maximum buffered item capacity (``0`` for rendezvous, ``math.inf`` for unbounded)."""

    open_send_streams: int
    """Count of open send stream handles attached to this channel."""

    open_receive_streams: int
    """Count of open receive stream handles attached to this channel."""


async def checkpoint() -> None:
    """Yield control to the running event loop once, allowing pending cancellations to fire."""
    await asyncio.sleep(0)


_CTX_UNSET: object = object()
_SHIELDED_OWNER_TASK_ID: contextvars.ContextVar[tuple[int, int] | None] = contextvars.ContextVar(
    "_vertebra_shielded_owner_task_id",
    default=None,
)


def current_task_id() -> int | None:
    """Return the active asyncio task id, preserving the owning task id across ``shield_cleanup``."""
    try:
        task = asyncio.current_task()
    except RuntimeError:
        return None
    if task is None:
        return None
    task_id = id(task)
    binding = _SHIELDED_OWNER_TASK_ID.get()
    if binding is not None and binding[0] == task_id:
        return binding[1]
    return task_id


async def shield_cleanup[T](
    awaitable: Awaitable[T],
    *,
    timeout: float | None = None,
) -> T:
    """Run a cleanup awaitable to completion even if external task cancellations arrive.

    If a cancellation hits while cleanup is in flight, this waits for ``awaitable`` to
    finish (or expire under ``timeout``) and then re-arms cancellation on the current task
    so later unshielded awaits still observe cancellation while consecutive
    ``shield_cleanup`` calls both complete cleanly. Any ``ContextVar`` updates performed
    by ``awaitable`` (such as clearing a pinned transaction lease) propagate back to the
    caller's context on exit.
    """
    if timeout is not None and math.isnan(timeout):
        if asyncio.iscoroutine(awaitable):
            awaitable.close()
        msg = "timeout must not be NaN"
        raise ValueError(msg)
    current = asyncio.current_task()
    loop = asyncio.get_running_loop()
    before_ctx: contextvars.Context | None = None
    child_ctx: contextvars.Context | None = None
    if isinstance(awaitable, asyncio.Future):
        task: asyncio.Future[T] = awaitable
    else:
        before_ctx = contextvars.copy_context()
        child_ctx = contextvars.copy_context()
        owner_task_id = current_task_id()
        task = loop.create_task(_run_shielded_coro(awaitable, owner_task_id), context=child_ctx)

    has_timeout = timeout is not None and not math.isinf(timeout)
    deadline = (loop.time() + max(0.0, timeout)) if has_timeout and timeout is not None else None
    cancelled_exc: asyncio.CancelledError | None = None
    propagating_cancel = False

    try:
        while True:
            remaining: float | None = None
            if deadline is not None:
                remaining = deadline - loop.time()
                if remaining <= 0.0:
                    cancelled_exc = await _cancel_and_drain_shielded(task, cancelled_exc)
                    raise TimeoutError
            try:
                if remaining is None:
                    result = await asyncio.shield(task)
                else:
                    result = await _await_with_timer(asyncio.shield(task), remaining, loop=loop)
                break
            except asyncio.CancelledError as exc:
                cancelled_exc = exc
                if task.cancelled():
                    propagating_cancel = True
                    raise
                if task.done():
                    result = task.result()
                    break
            except TimeoutError:
                cancelled_exc = await _cancel_and_drain_shielded(task, cancelled_exc)
                raise
    finally:
        if before_ctx is not None and child_ctx is not None:
            for var, value in child_ctx.items():
                if var is _SHIELDED_OWNER_TASK_ID:
                    continue
                if before_ctx.get(var, _CTX_UNSET) is not value:
                    var.set(value)
        if cancelled_exc is not None and not propagating_cancel and current is not None:
            current.uncancel()
            current.cancel(*cancelled_exc.args)
    return result


class CancelScope:
    """Cancellable async scope built on Python 3.12+ ``Task.cancelling`` and ``Task.uncancel``."""

    __slots__ = (
        "_base_cancelling",
        "_cancel_called",
        "_cancel_delivered",
        "_cancelled_caught",
        "_deadline",
        "_handle",
        "_lock",
        "_loop",
        "_loop_thread_id",
        "_task",
    )

    def __init__(self, *, deadline: float | None = None) -> None:
        """Initialize a cancel scope with an optional monotonic loop deadline."""
        self._deadline = deadline
        self._lock = threading.Lock()
        self._task: asyncio.Task[Any] | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._loop_thread_id: int | None = None
        self._base_cancelling = 0
        self._cancel_called = False
        self._cancel_delivered = False
        self._cancelled_caught = False
        self._handle: asyncio.Handle | None = None

    @property
    def cancel_called(self) -> bool:
        """Return True once ``cancel()`` has been called or the deadline fired."""
        return self._cancel_called

    @property
    def cancelled_caught(self) -> bool:
        """Return True if this scope suppressed its own cancellation on exit."""
        return self._cancelled_caught

    @property
    def deadline(self) -> float:
        """Return the configured monotonic deadline or ``math.inf``."""
        return math.inf if self._deadline is None else self._deadline

    def cancel(self) -> None:
        """Cancel the active scope, safe to call before entry, from sibling tasks, or other threads."""
        threadsafe_loop: asyncio.AbstractEventLoop | None = None
        cancel_target: asyncio.Task[Any] | None = None
        with self._lock:
            if self._cancel_called:
                return
            self._cancel_called = True
            threadsafe_loop, cancel_target = self._schedule_trigger_locked()
        if threadsafe_loop is not None:
            with contextlib.suppress(RuntimeError):
                threadsafe_loop.call_soon_threadsafe(self._deliver_on_loop)
        elif cancel_target is not None:
            cancel_target.cancel()

    async def __aenter__(self) -> Self:
        """Bind this scope to the current asyncio task and arm any deadline or prior cancellation."""
        task = asyncio.current_task()
        if task is None:
            msg = "CancelScope requires a running asyncio Task"
            raise RuntimeError(msg)
        loop = asyncio.get_running_loop()
        threadsafe_loop: asyncio.AbstractEventLoop | None = None
        cancel_target: asyncio.Task[Any] | None = None
        with self._lock:
            self._task = task
            self._loop = loop
            self._loop_thread_id = threading.get_ident()
            self._base_cancelling = task.cancelling()
            if self._cancel_called:
                threadsafe_loop, cancel_target = self._schedule_trigger_locked()
            elif self._deadline is not None and math.isfinite(self._deadline):
                self._handle = loop.call_at(self._deadline, self._deliver_on_loop)
        if threadsafe_loop is not None:
            with contextlib.suppress(RuntimeError):
                threadsafe_loop.call_soon_threadsafe(self._deliver_on_loop)
        elif cancel_target is not None:
            cancel_target.cancel()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> bool:
        """Disarm timers, uncancel our own cancellation request, and drain pending cancels safely."""
        _ = (exc_val, exc_tb)
        with self._lock:
            if self._handle is not None:
                self._handle.cancel()
                self._handle = None
            task = self._task
            delivered = self._cancel_delivered
            self._task = None
            self._loop = None
            self._loop_thread_id = None
            self._cancel_delivered = False
        if task is None:
            return False

        if delivered:
            if exc_type is asyncio.CancelledError:
                remaining = task.uncancel()
                if remaining <= self._base_cancelling:
                    self._cancelled_caught = True
                    return True
                return False
            drained = False
            try:
                await asyncio.sleep(0)
            except asyncio.CancelledError:
                drained = True
                remaining = task.uncancel()
                if remaining <= self._base_cancelling:
                    self._cancelled_caught = True
                    return False
                raise
            if not drained:
                task.uncancel()
        return False

    def _schedule_trigger_locked(
        self,
    ) -> tuple[asyncio.AbstractEventLoop | None, asyncio.Task[Any] | None]:
        task = self._task
        loop = self._loop
        if task is None or loop is None or task.done() or self._cancel_delivered:
            return None, None
        if self._loop_thread_id is not None and threading.get_ident() != self._loop_thread_id:
            return loop, None
        if self._handle is not None:
            self._handle.cancel()
            self._handle = None
        if task is asyncio.current_task():
            self._handle = loop.call_soon(self._deliver_on_loop)
            return None, None
        self._cancel_delivered = True
        return None, task

    def _deliver_on_loop(self) -> None:
        cancel_target: asyncio.Task[Any] | None = None
        with self._lock:
            if self._handle is not None:
                self._handle.cancel()
                self._handle = None
            task = self._task
            if task is not None and not task.done() and not self._cancel_delivered:
                self._cancel_called = True
                self._cancel_delivered = True
                cancel_target = task
        if cancel_target is not None:
            cancel_target.cancel()


class MoveOnScope:
    """Async context manager that suppresses ``TimeoutError`` and records ``cancelled_caught``."""

    __slots__ = ("_cancelled_caught", "_delay", "_inner_cm")

    def __init__(self, delay: float | None) -> None:
        """Initialize a timeout scope that suppresses its own timeout."""
        self._delay = delay
        self._cancelled_caught = False
        self._inner_cm: asyncio.Timeout | None = None

    @property
    def cancelled_caught(self) -> bool:
        """Return True if the timeout expired and exited the block early."""
        return self._cancelled_caught

    async def __aenter__(self) -> Self:
        """Arm the timeout when ``delay`` is finite."""
        if self._delay is not None and not math.isinf(self._delay):
            self._inner_cm = asyncio.timeout(max(0.0, self._delay))
            await self._inner_cm.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> bool:
        """Suppress ``TimeoutError`` caused by this scope and record ``cancelled_caught``."""
        if self._inner_cm is None:
            return False
        try:
            await self._inner_cm.__aexit__(exc_type, exc_val, exc_tb)
        except TimeoutError:
            self._cancelled_caught = True
            return True
        return False


@contextlib.asynccontextmanager
async def fail_after(delay: float | None) -> AsyncGenerator[None]:
    """Raise ``TimeoutError`` if the enclosed async block does not finish within ``delay`` seconds."""
    if delay is None or math.isinf(delay):
        yield
        return
    async with asyncio.timeout(max(0.0, delay)):
        yield


def move_on_after(delay: float | None) -> MoveOnScope:
    """Return an async context manager that cancels and exits cleanly after ``delay`` seconds."""
    return MoveOnScope(delay)


class TaskGroup:
    """Structured-concurrency asyncio task group supporting ``start_soon`` and ``cancel()``."""

    __slots__ = (
        "_aborting",
        "_base_cancelling",
        "_cancel_called",
        "_entered",
        "_errors",
        "_exited",
        "_exiting",
        "_host_cancel_delivered",
        "_host_task",
        "_loop",
        "_tasks",
    )

    def __init__(self) -> None:
        """Initialize an empty task group."""
        self._loop: asyncio.AbstractEventLoop | None = None
        self._host_task: asyncio.Task[Any] | None = None
        self._base_cancelling = 0
        self._tasks: set[asyncio.Task[Any]] = set()
        self._errors: list[BaseException] = []
        self._cancel_called = False
        self._aborting = False
        self._host_cancel_delivered = False
        self._entered = False
        self._exiting = False
        self._exited = False

    @property
    def cancel_called(self) -> bool:
        """Return True once ``cancel()`` has been requested on this group."""
        return self._cancel_called

    def start_soon[**P](
        self,
        func: Callable[P, Coroutine[Any, Any, Any]],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> asyncio.Task[Any]:
        """Schedule a coroutine callable inside this task group."""
        if not self._entered or self._exited or self._loop is None:
            msg = "TaskGroup is not active"
            raise RuntimeError(msg)
        coro = func(*args, **kwargs)
        if self._is_stopping():
            coro.close()
            return self._loop.create_task(_pre_cancelled())
        task: asyncio.Task[Any] = self._loop.create_task(coro)
        self._tasks.add(task)
        if task.done():
            self._on_task_done(task)
            return task
        task.add_done_callback(self._on_task_done)
        if self._is_stopping():
            task.cancel()
        return task

    def cancel(self) -> None:
        """Cancel all running child tasks and the host block without raising an error."""
        if self._cancel_called:
            return
        self._cancel_called = True
        self._abort_children(cancel_host=True)

    async def __aenter__(self) -> Self:
        """Bind this task group to the running task and event loop."""
        if self._entered:
            msg = "TaskGroup has already been entered"
            raise RuntimeError(msg)
        task = asyncio.current_task()
        if task is None:
            msg = "TaskGroup requires a running asyncio Task"
            raise RuntimeError(msg)
        self._entered = True
        self._loop = asyncio.get_running_loop()
        self._host_task = task
        self._base_cancelling = task.cancelling()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> bool:
        """Wait for all child tasks, cancel peers on error or cancellation, and surface ExceptionGroups."""
        _ = exc_tb
        host_task = self._host_task
        self._exiting = True

        propagate_cancellation: BaseException | None = None
        if exc_type is asyncio.CancelledError and exc_val is not None:
            if self._host_cancel_delivered and host_task is not None:
                self._host_cancel_delivered = False
                remaining = host_task.uncancel()
                if remaining > self._base_cancelling:
                    propagate_cancellation = exc_val
            else:
                propagate_cancellation = exc_val
            if propagate_cancellation is not None:
                self._abort_children(cancel_host=False)
        elif exc_val is not None:
            self._errors.append(exc_val)
            self._abort_children(cancel_host=False)
            if self._host_cancel_delivered and host_task is not None:
                propagate_cancellation = await self._drain_host_cancel(host_task)
        elif self._host_cancel_delivered and host_task is not None:
            propagate_cancellation = await self._drain_host_cancel(host_task)
            if propagate_cancellation is not None:
                self._abort_children(cancel_host=False)

        while self._tasks:
            done_now = [t for t in self._tasks if t.done()]
            for finished in done_now:
                self._on_task_done(finished)
            pending = tuple(t for t in self._tasks if not t.done())
            if not pending:
                break
            try:
                await asyncio.gather(*pending, return_exceptions=True)
            except asyncio.CancelledError as wait_exc:
                if self._host_cancel_delivered and host_task is not None:
                    self._host_cancel_delivered = False
                    remaining = host_task.uncancel()
                    if remaining > self._base_cancelling:
                        propagate_cancellation = wait_exc
                else:
                    propagate_cancellation = wait_exc
                self._abort_children(cancel_host=False)

        self._exited = True
        self._host_task = None
        self._loop = None

        if self._errors:
            if len(self._errors) == 1 and isinstance(self._errors[0], (KeyboardInterrupt, SystemExit)):
                raise self._errors[0]
            if any(not isinstance(err, Exception) for err in self._errors):
                raise BaseExceptionGroup("unhandled errors in a TaskGroup", self._errors)
            exceptions = [err for err in self._errors if isinstance(err, Exception)]
            raise ExceptionGroup("unhandled errors in a TaskGroup", exceptions)

        if propagate_cancellation is not None:
            if exc_val is propagate_cancellation:
                return False
            raise propagate_cancellation

        return exc_type is asyncio.CancelledError

    def _is_stopping(self) -> bool:
        return self._aborting or self._cancel_called

    async def _drain_host_cancel(self, host_task: asyncio.Task[Any]) -> BaseException | None:
        self._host_cancel_delivered = False
        drained = False
        try:
            await asyncio.sleep(0)
        except asyncio.CancelledError as drain_exc:
            drained = True
            remaining = host_task.uncancel()
            if remaining > self._base_cancelling:
                return drain_exc
            return None
        if not drained:
            host_task.uncancel()
        return None

    def _abort_children(self, *, cancel_host: bool) -> None:
        self._aborting = True
        for task in tuple(self._tasks):
            if not task.done():
                task.cancel()
        if cancel_host and not self._exiting and not self._host_cancel_delivered:
            host = self._host_task
            if host is not None and not host.done():
                self._host_cancel_delivered = True
                host.cancel()

    def _on_task_done(self, task: asyncio.Task[Any]) -> None:
        if task not in self._tasks:
            return
        self._tasks.discard(task)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            self._errors.append(exc)
            self._abort_children(cancel_host=True)


class MemorySendStream[T]:
    """Async send endpoint for an in-memory object channel."""

    __slots__ = ("_closed", "_state")

    def __init__(self, state: "_MemoryChannelState[T]") -> None:
        """Wrap shared channel state."""
        self._state = state
        self._closed = False

    def statistics(self) -> ChannelStatistics:
        """Return queue depth and open stream counts."""
        return self._state.statistics()

    def clone(self) -> "MemorySendStream[T]":
        """Return a new send handle sharing the underlying channel."""
        if self._closed:
            raise ClosedResourceError
        self._state.open_send_streams += 1
        return MemorySendStream(self._state)

    def send_nowait(self, item: T) -> None:
        """Enqueue ``item`` without blocking or raise ``WouldBlock`` / ``BrokenResourceError``."""
        if self._closed:
            raise ClosedResourceError
        self._state.send_nowait(item)

    async def send(self, item: T) -> None:
        """Deliver ``item`` to the channel, waiting if the buffer is full."""
        if self._closed:
            raise ClosedResourceError
        try:
            self._state.send_nowait(item)
        except WouldBlock:
            pass
        else:
            return
        loop = asyncio.get_running_loop()
        waiter: asyncio.Future[None] = loop.create_future()
        entry = (item, waiter)
        self._state.send_waiters.append(entry)
        try:
            await waiter
        except BaseException:
            if not waiter.done():
                waiter.cancel()
            if waiter.cancelled():
                with contextlib.suppress(ValueError):
                    self._state.send_waiters.remove(entry)
            raise

    def close(self) -> None:
        """Close this send handle and signal EOF to receivers when the last sender closes."""
        if self._closed:
            return
        self._closed = True
        self._state.open_send_streams -= 1
        if self._state.open_send_streams == 0:
            self._state.wake_receivers_eof()

    async def aclose(self) -> None:
        """Asynchronously close this send handle."""
        self.close()

    def __enter__(self) -> Self:
        """Enter synchronous context."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> None:
        """Close on synchronous context exit."""
        _ = (exc_type, exc_val, exc_tb)
        self.close()

    async def __aenter__(self) -> Self:
        """Enter async context."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> None:
        """Close on async context exit."""
        _ = (exc_type, exc_val, exc_tb)
        self.close()


class MemoryReceiveStream[T]:
    """Async receive endpoint for an in-memory object channel."""

    __slots__ = ("_active_waiters", "_closed", "_state")

    def __init__(self, state: "_MemoryChannelState[T]") -> None:
        """Wrap shared channel state."""
        self._state = state
        self._closed = False
        self._active_waiters: set[asyncio.Future[T]] = set()

    def statistics(self) -> ChannelStatistics:
        """Return queue depth and open stream counts."""
        return self._state.statistics()

    def clone(self) -> "MemoryReceiveStream[T]":
        """Return a new receive handle sharing the underlying channel."""
        if self._closed:
            raise ClosedResourceError
        self._state.open_receive_streams += 1
        return MemoryReceiveStream(self._state)

    def receive_nowait(self) -> T:
        """Return the next queued item without waiting or raise ``WouldBlock`` / ``EndOfStream``."""
        if self._closed:
            raise ClosedResourceError
        return self._state.receive_nowait()

    async def receive(self, *, timeout: float | None = None) -> T:
        """Await the next item from the channel, with an optional task-less-safe loop timer timeout."""
        if self._closed:
            raise ClosedResourceError
        try:
            return self._state.receive_nowait()
        except WouldBlock:
            pass
        loop = asyncio.get_running_loop()
        waiter: asyncio.Future[T] = loop.create_future()
        self._state.receive_waiters.append(waiter)
        self._active_waiters.add(waiter)
        try:
            if timeout is None or math.isinf(timeout):
                return await waiter
            return await _await_with_timer(waiter, max(0.0, timeout), loop=loop)
        except BaseException:
            if not waiter.done():
                waiter.cancel()
                with contextlib.suppress(ValueError):
                    self._state.receive_waiters.remove(waiter)
            elif waiter.cancelled():
                with contextlib.suppress(ValueError):
                    self._state.receive_waiters.remove(waiter)
            elif waiter.exception() is None:
                self._state.requeue_front(waiter.result())
            raise
        finally:
            self._active_waiters.discard(waiter)

    def close(self) -> None:
        """Close this receive handle, waking blocked receivers and blocked senders when last receiver closes."""
        if self._closed:
            return
        self._closed = True
        for waiter in tuple(self._active_waiters):
            with contextlib.suppress(ValueError):
                self._state.receive_waiters.remove(waiter)
            if not waiter.done():
                waiter.set_exception(ClosedResourceError())
        self._active_waiters.clear()
        self._state.open_receive_streams -= 1
        if self._state.open_receive_streams == 0:
            self._state.wake_senders_broken()

    async def aclose(self) -> None:
        """Asynchronously close this receive handle."""
        self.close()

    def __aiter__(self) -> Self:
        """Iterate asynchronously over items until ``EndOfStream``."""
        return self

    async def __anext__(self) -> T:
        """Yield the next item or stop on ``EndOfStream``."""
        try:
            return await self.receive()
        except EndOfStream:
            raise StopAsyncIteration from None

    def __enter__(self) -> Self:
        """Enter synchronous context."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> None:
        """Close on synchronous context exit."""
        _ = (exc_type, exc_val, exc_tb)
        self.close()

    async def __aenter__(self) -> Self:
        """Enter async context."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> None:
        """Close on async context exit."""
        _ = (exc_type, exc_val, exc_tb)
        self.close()


def create_memory_channel[T](
    max_buffer_size: int | float = 0,
) -> tuple[MemorySendStream[T], MemoryReceiveStream[T]]:
    """Create a connected ``(MemorySendStream[T], MemoryReceiveStream[T])`` pair.

    Args:
        max_buffer_size: ``0`` for unbuffered rendezvous, a positive integer for bounded
            buffering, or ``math.inf`` for an unbounded buffer.

    Returns:
        Tuple of ``(send_stream, receive_stream)``.
    """
    if max_buffer_size != math.inf and (
        isinstance(max_buffer_size, bool) or not isinstance(max_buffer_size, int) or max_buffer_size < 0
    ):
        msg = "max_buffer_size must be a non-negative integer or math.inf"
        raise ValueError(msg)
    state: _MemoryChannelState[T] = _MemoryChannelState(max_buffer_size)
    return MemorySendStream(state), MemoryReceiveStream(state)


class _MemoryChannelState[T]:
    """Shared buffer, waiter queues, and open-handle counts for an in-memory channel."""

    __slots__ = (
        "buffer",
        "max_buffer_size",
        "open_receive_streams",
        "open_send_streams",
        "receive_waiters",
        "send_waiters",
    )

    def __init__(self, max_buffer_size: int | float) -> None:
        self.max_buffer_size = max_buffer_size
        self.buffer: collections.deque[T] = collections.deque()
        self.open_send_streams = 1
        self.open_receive_streams = 1
        self.receive_waiters: collections.deque[asyncio.Future[T]] = collections.deque()
        self.send_waiters: collections.deque[tuple[T, asyncio.Future[None]]] = collections.deque()

    def statistics(self) -> ChannelStatistics:
        """Return current queue utilization and open handle counts."""
        return ChannelStatistics(
            current_buffer_used=len(self.buffer),
            max_buffer_size=self.max_buffer_size,
            open_send_streams=self.open_send_streams,
            open_receive_streams=self.open_receive_streams,
        )

    def send_nowait(self, item: T) -> None:
        """Deliver ``item`` directly to a waiting receiver or enqueue into the buffer."""
        if self.open_receive_streams == 0:
            raise BrokenResourceError
        while self.receive_waiters:
            waiter = self.receive_waiters.popleft()
            if not waiter.done():
                waiter.set_result(item)
                return
        if len(self.buffer) < self.max_buffer_size:
            self.buffer.append(item)
            return
        raise WouldBlock

    def receive_nowait(self) -> T:
        """Pop the next buffered item or rendezvous directly with a waiting sender."""
        if self.buffer:
            item = self.buffer.popleft()
            self._promote_sender_to_buffer()
            return item
        while self.send_waiters:
            item, sender_fut = self.send_waiters.popleft()
            if not sender_fut.done():
                sender_fut.set_result(None)
                return item
        if self.open_send_streams == 0:
            raise EndOfStream
        raise WouldBlock

    def requeue_front(self, item: T) -> None:
        """Return an undelivered item from a cancelled receiver to the next waiter or front of buffer."""
        while self.receive_waiters:
            waiter = self.receive_waiters.popleft()
            if not waiter.done():
                waiter.set_result(item)
                return
        self.buffer.appendleft(item)

    def wake_receivers_eof(self) -> None:
        """Notify all blocked receivers with ``EndOfStream`` once all senders close."""
        while self.receive_waiters:
            waiter = self.receive_waiters.popleft()
            if not waiter.done():
                waiter.set_exception(EndOfStream())

    def wake_senders_broken(self) -> None:
        """Notify all blocked senders with ``BrokenResourceError`` once all receivers close."""
        while self.send_waiters:
            _, sender_fut = self.send_waiters.popleft()
            if not sender_fut.done():
                sender_fut.set_exception(BrokenResourceError())

    def _promote_sender_to_buffer(self) -> None:
        while self.send_waiters and len(self.buffer) < self.max_buffer_size:
            item, sender_fut = self.send_waiters.popleft()
            if not sender_fut.done():
                self.buffer.append(item)
                sender_fut.set_result(None)


async def _run_shielded_coro[T](awaitable: Awaitable[T], owner_task_id: int | None) -> T:
    if owner_task_id is not None:
        shield_task = asyncio.current_task()
        if shield_task is not None:
            _SHIELDED_OWNER_TASK_ID.set((id(shield_task), owner_task_id))
    return await awaitable


async def _pre_cancelled() -> None:
    raise asyncio.CancelledError


async def _cancel_and_drain_shielded(
    task: asyncio.Future[Any],
    cancelled_exc: asyncio.CancelledError | None,
) -> asyncio.CancelledError | None:
    if not task.done():
        task.cancel()
    while not task.done():
        try:
            await asyncio.wait({task})
        except asyncio.CancelledError as exc:
            cancelled_exc = exc
    if task.done() and not task.cancelled():
        task.exception()
    return cancelled_exc


async def _await_with_timer[T](
    fut: asyncio.Future[T],
    timeout: float,
    *,
    loop: asyncio.AbstractEventLoop,
) -> T:
    """Await ``fut`` with a loop timer that works even when stepped outside an ``asyncio.Task``."""
    timed_out = False

    def _expire() -> None:
        nonlocal timed_out
        if not fut.done():
            timed_out = True
            fut.cancel()

    handle = loop.call_later(timeout, _expire)
    try:
        return await fut
    except asyncio.CancelledError:
        if timed_out:
            raise TimeoutError from None
        raise
    finally:
        handle.cancel()
        if not fut.done():
            fut.cancel()
