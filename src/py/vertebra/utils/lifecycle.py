"""Application and server lifecycle coordination primitives."""

import time
from typing import Any

__all__ = ("LameDuckController",)


class LameDuckController:
    """Manages graceful lame-duck health check drain before socket closure on SIGTERM."""

    def __init__(self, drain_grace_seconds: float = 10.0) -> None:
        self.drain_grace_seconds = drain_grace_seconds
        self._lame_duck = False
        self._entered_at: float | None = None
        self._in_flight: int = 0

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
        return self._in_flight

    @property
    def entered_at(self) -> float | None:
        """Return the Unix timestamp when lame-duck mode started."""
        return self._entered_at

    def acquire_request(self, count: int = 1) -> None:
        """Increment the count of active in-flight requests."""
        self._in_flight += count

    def release_request(self, count: int = 1) -> None:
        """Decrement the count of active in-flight requests."""
        self._in_flight = max(0, self._in_flight - count)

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
