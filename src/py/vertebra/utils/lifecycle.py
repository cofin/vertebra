"""Application and server lifecycle coordination primitives."""

import asyncio
import threading
import time
from collections.abc import Coroutine
from concurrent.futures import Future
from typing import Any

__all__ = ("LameDuckController",)


class LameDuckController:
    """Manages graceful lame-duck health check drain before socket closure on SIGTERM."""

    def __init__(self, drain_grace_seconds: float = 10.0) -> None:
        self.drain_grace_seconds = drain_grace_seconds
        self._lame_duck = False
        self._entered_at: float | None = None
        self._in_flight: int = 0
        self._lock = threading.Lock()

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
            return self._in_flight

    @property
    def entered_at(self) -> float | None:
        """Return the Unix timestamp when lame-duck mode started."""
        return self._entered_at

    def acquire_request(self, count: int = 1) -> None:
        """Increment the count of active in-flight requests."""
        if count <= 0:
            return
        with self._lock:
            self._in_flight += count

    def release_request(self, count: int = 1) -> None:
        """Decrement the count of active in-flight requests, clamping at zero."""
        if count <= 0:
            return
        with self._lock:
            self._in_flight = max(0, self._in_flight - count)

    def track_task(self, task: asyncio.Future[Any] | Future[Any]) -> None:
        """Acquire an in-flight slot for ``task`` and release it on completion or cancellation."""
        self.acquire_request(1)
        try:
            task.add_done_callback(self._release_tracked_task)
        except Exception:
            self.release_request(1)
            raise

    def track_coro[T](self, coro: Coroutine[Any, Any, T]) -> Coroutine[Any, Any, T]:
        """Acquire an in-flight slot immediately and release it when ``coro`` completes or cancels."""
        self.acquire_request(1)

        async def _tracked() -> T:
            try:
                return await coro
            finally:
                self.release_request(1)

        return _tracked()

    def _release_tracked_task(self, _task: object) -> None:
        """Release one in-flight request slot when a tracked task or future completes."""
        self.release_request(1)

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
