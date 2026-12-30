"""Application and server lifecycle coordination primitives."""

import asyncio
import functools
import threading
import time
import weakref
from collections.abc import Coroutine, Generator, Sequence
from concurrent.futures import Future
from typing import Any, Final

from vertebra._vertebra import _active_request_tasks

__all__ = ("LameDuckController",)

_IN_FLIGHT_SHARD_COUNT: Final[int] = 32
_IN_FLIGHT_SHARD_MASK: Final[int] = _IN_FLIGHT_SHARD_COUNT - 1
_U64_MASK: Final[int] = 0xFFFF_FFFF_FFFF_FFFF


class LameDuckController:
    """Manages graceful lame-duck health check drain before socket closure on SIGTERM.

    In-flight counts are striped across per-thread shards to avoid cross-worker lock
    contention on free-threaded builds, and single-threaded event loops may register a
    lock-free local counter via ``_create_local_counter``.
    """

    def __init__(self, drain_grace_seconds: float = 10.0) -> None:
        self.drain_grace_seconds = drain_grace_seconds
        self._lame_duck = False
        self._entered_at: float | None = None
        self._shards: tuple[_InFlightShard, ...] = tuple(_InFlightShard() for _ in range(_IN_FLIGHT_SHARD_COUNT))
        self._local_counters: list[weakref.ref[_LocalInFlightCounter]] = []
        self._lock = threading.RLock()

    @property
    def is_lame_duck(self) -> bool:
        """Return whether the server has entered lame-duck drain mode."""
        return self._lame_duck

    @property
    def is_draining(self) -> bool:
        """Return True when the controller is actively draining requests."""
        return self._lame_duck

    @property
    def in_flight(self) -> int:
        """Return the number of currently active in-flight requests."""
        with self._lock:
            acquired = 0
            total = 0
            try:
                for shard in self._shards:
                    shard.lock.acquire()
                    acquired += 1
                    total += shard.value
            finally:
                for idx in range(acquired):
                    self._shards[idx].lock.release()
            if self._local_counters:
                alive: list[weakref.ref[_LocalInFlightCounter]] = []
                for ref in self._local_counters:
                    counter = ref()
                    if counter is not None:
                        alive.append(ref)
                        total += counter.value
                if len(alive) != len(self._local_counters):
                    self._local_counters = alive
            total += _active_request_tasks()
            return total

    @property
    def entered_at(self) -> float | None:
        """Return the Unix timestamp when lame-duck mode started."""
        return self._entered_at

    def acquire_request(self, count: int = 1) -> None:
        """Increment the count of active in-flight requests."""
        if count <= 0:
            return
        self._acquire_shard(count)

    def release_request(self, count: int = 1) -> None:
        """Decrement the count of active in-flight requests, clamping at zero."""
        if count <= 0:
            return
        self._release_shard(self._shards[_thread_shard_index(_IN_FLIGHT_SHARD_MASK)], count)

    def track_task(self, task: asyncio.Future[Any] | Future[Any]) -> None:
        """Acquire an in-flight slot for ``task`` and release it on completion or cancellation."""
        shard = self._acquire_shard(1)
        try:
            task.add_done_callback(functools.partial(self._release_tracked_task, shard))
        except Exception:
            self._release_shard(shard, 1)
            raise

    def track_coro[T](self, coro: Coroutine[Any, Any, T]) -> Coroutine[Any, Any, T]:
        """Acquire an in-flight slot and release it when ``coro`` finishes, cancels, closes, or is dropped."""
        shard = self._acquire_shard(1)
        return _TrackedCoroutine(coro, self, shard)

    def track_coros[T](self, coros: Sequence[Coroutine[Any, Any, T]]) -> list[Coroutine[Any, Any, T]]:
        """Acquire in-flight slots for ``coros`` in one shard lock operation and return tracked wrappers."""
        count = len(coros)
        if count == 0:
            return []
        shard = self._acquire_shard(count)
        return [_TrackedCoroutine(coro, self, shard) for coro in coros]

    def enter_lame_duck(self) -> None:
        """Transition the server into lame-duck mode so readiness checks return 503."""
        if not self._lame_duck:
            self._lame_duck = True
            self._entered_at = time.time()

    def readiness_status(self) -> tuple[int, dict[str, Any]]:
        """Return (http_status, payload) for /healthz or readiness probes."""
        if self._lame_duck:
            return 503, {"status": "lame_duck", "entered_at": self._entered_at}
        return 200, {"status": "ok"}

    def _create_local_counter(self) -> "_LocalInFlightCounter":
        """Register and return a single-writer in-flight counter owned by one event-loop thread."""
        counter = _LocalInFlightCounter()
        with self._lock:
            self._local_counters = [ref for ref in self._local_counters if ref() is not None]
            self._local_counters.append(weakref.ref(counter))
        return counter

    def _acquire_shard(self, count: int) -> "_InFlightShard":
        shard = self._shards[_thread_shard_index(_IN_FLIGHT_SHARD_MASK)]
        with shard.lock:
            shard.value += count
        return shard

    def _release_shard(self, shard: "_InFlightShard", count: int) -> None:
        with shard.lock:
            if shard.value >= count:
                shard.value -= count
                return
        self._release_across_shards(count)

    def _release_across_shards(self, count: int) -> None:
        with self._lock:
            acquired = 0
            try:
                for shard in self._shards:
                    shard.lock.acquire()
                    acquired += 1
                remaining = count
                for shard in self._shards:
                    if shard.value <= 0:
                        continue
                    if shard.value >= remaining:
                        shard.value -= remaining
                        return
                    remaining -= shard.value
                    shard.value = 0
            finally:
                for idx in range(acquired):
                    self._shards[idx].lock.release()

    def _release_tracked_task(self, shard: "_InFlightShard", _task: object) -> None:
        """Release the acquired shard slot when a tracked task or future completes."""
        self._release_shard(shard, 1)


class _InFlightShard:
    """Single lock-guarded counter stripe for ``LameDuckController``."""

    __slots__ = ("lock", "value")

    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.value = 0


class _LocalInFlightCounter:
    """Single-writer in-flight counter mutated solely by its owning event-loop thread."""

    __slots__ = ("__weakref__", "value")

    def __init__(self) -> None:
        self.value = 0

    def release_task(self, _task: object) -> None:
        """Decrement the counter when a tracked task finishes or is cancelled."""
        if self.value > 0:
            self.value -= 1


class _TrackedCoroutine[T](Coroutine[Any, Any, T], Generator[Any, Any, T]):
    """Coroutine wrapper that releases its in-flight slot and closes the inner coroutine on close or drop."""

    __slots__ = ("_controller", "_coro", "_shard", "_started")

    def __init__(
        self,
        coro: Coroutine[Any, Any, T],
        controller: LameDuckController,
        shard: _InFlightShard,
    ) -> None:
        self._coro = coro
        self._controller = controller
        self._shard: _InFlightShard | None = shard
        self._started = False

    def __await__(self) -> Generator[Any, None, T]:
        return self

    def __iter__(self) -> "_TrackedCoroutine[T]":
        return self

    def __next__(self) -> Any:
        return self.send(None)

    def __del__(self) -> None:
        if self._shard is not None:
            self.close()

    def __getattr__(self, name: str) -> Any:
        if name in ("__name__", "__qualname__"):
            return str(getattr(self._coro, name, "_TrackedCoroutine"))
        msg = f"{type(self).__name__!r} object has no attribute {name!r}"
        raise AttributeError(msg)

    @property
    def cr_code(self) -> Any:
        return getattr(self._coro, "cr_code", None)

    @property
    def cr_frame(self) -> Any:
        return getattr(self._coro, "cr_frame", None)

    def send(self, value: Any) -> Any:
        """Advance the wrapped coroutine, releasing the slot on return or exception."""
        self._started = True
        try:
            return self._coro.send(value)
        except BaseException:
            self._release()
            raise

    def throw(self, typ: Any, val: Any = None, tb: Any = None) -> Any:
        """Throw an exception into the wrapped coroutine, releasing the slot if it exits."""
        self._started = True
        try:
            if val is None and tb is None:
                return self._coro.throw(typ)
            return self._coro.throw(typ, val, tb)
        except BaseException:
            self._release()
            raise

    def close(self) -> None:
        """Close the wrapped coroutine and release the in-flight slot even if never started."""
        try:
            self._coro.close()
        finally:
            self._release()

    def close_if_unstarted(self) -> None:
        """Close and release this wrapper only when it has not yet been stepped."""
        if not self._started:
            self.close()

    def _release(self) -> None:
        shard = self._shard
        if shard is not None:
            self._shard = None
            self._controller._release_shard(shard, 1)


def _thread_shard_index(mask: int) -> int:
    """Mix ``threading.get_ident()`` with splitmix64 so page-aligned thread IDs do not alias one shard."""
    ident = threading.get_ident()
    mixed = ((ident ^ (ident >> 30)) * 0xBF58_476D_1CE4_E5B9) & _U64_MASK
    mixed = ((mixed ^ (mixed >> 27)) * 0x94D0_49BB_1331_11EB) & _U64_MASK
    return (mixed ^ (mixed >> 31)) & mask
