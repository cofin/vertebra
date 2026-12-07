"""Thread-safe SSR circuit breaker with CLOSED, OPEN, and HALF_OPEN states."""

from __future__ import annotations

import threading
import time
from enum import StrEnum
from typing import TYPE_CHECKING, Literal, Self

if TYPE_CHECKING:
    from collections.abc import Callable
    from types import TracebackType

__all__ = (
    "CircuitBreakerOpenError",
    "CircuitState",
    "SSRCircuitBreaker",
)


class CircuitState(StrEnum):
    """Lifecycle states of an SSR circuit breaker."""

    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitBreakerOpenError(RuntimeError):
    """Raised when an SSR render is attempted while the circuit breaker is open."""

    def __init__(self, message: str = "SSR circuit breaker is open", *, retry_after: float | None = None) -> None:
        """Initialize the error with an optional remaining cooldown duration in seconds."""
        super().__init__(message)
        self.retry_after = retry_after


class SSRCircuitBreaker:
    """Thread-safe circuit breaker guarding SSR render calls against cascading timeouts or crashes."""

    __slots__ = (
        "_clock",
        "_failure_count",
        "_failure_threshold",
        "_half_open_probe_in_flight",
        "_lock",
        "_opened_at",
        "_reset_timeout",
        "_state",
    )

    def __init__(
        self,
        failure_threshold: int = 3,
        reset_timeout: float = 30.0,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """Initialize the circuit breaker with failure threshold, reset timeout, and monotonic clock."""
        if failure_threshold < 1:
            msg = f"SSRCircuitBreaker.failure_threshold must be >= 1, got {failure_threshold}"
            raise ValueError(msg)
        if reset_timeout < 0.0:
            msg = f"SSRCircuitBreaker.reset_timeout must be >= 0.0, got {reset_timeout}"
            raise ValueError(msg)
        self._failure_threshold: int = failure_threshold
        self._reset_timeout: float = float(reset_timeout)
        self._clock: Callable[[], float] = clock
        self._lock = threading.Lock()
        self._state: CircuitState = CircuitState.CLOSED
        self._failure_count: int = 0
        self._opened_at: float = 0.0
        self._half_open_probe_in_flight: bool = False

    @property
    def state(self) -> CircuitState:
        """Current circuit breaker state, promoting OPEN to HALF_OPEN once the reset timeout elapses."""
        with self._lock:
            return self._effective_state_locked()

    @property
    def failure_count(self) -> int:
        """Consecutive failure count recorded since the last success or reset."""
        with self._lock:
            return self._failure_count

    @property
    def failure_threshold(self) -> int:
        """Configured consecutive failure threshold that trips the circuit open."""
        return self._failure_threshold

    @property
    def reset_timeout(self) -> float:
        """Configured cooldown in seconds before an open circuit allows a half-open probe."""
        return self._reset_timeout

    @property
    def can_execute(self) -> bool:
        """Return True when a call would currently be permitted without mutating probe state."""
        with self._lock:
            current = self._effective_state_locked()
            if current is CircuitState.CLOSED:
                return True
            if current is CircuitState.HALF_OPEN:
                return not self._half_open_probe_in_flight
            return False

    def allow_request(self) -> bool:
        """Attempt to acquire permission for an SSR render call under lock."""
        with self._lock:
            if self._state is CircuitState.CLOSED:
                return True
            if self._state is CircuitState.OPEN:
                if self._clock() - self._opened_at >= self._reset_timeout:
                    self._state = CircuitState.HALF_OPEN
                    self._half_open_probe_in_flight = True
                    return True
                return False
            if not self._half_open_probe_in_flight:
                self._half_open_probe_in_flight = True
                return True
            return False

    def record_success(self) -> None:
        """Record a successful SSR render and close the circuit."""
        with self._lock:
            self._state = CircuitState.CLOSED
            self._failure_count = 0
            self._opened_at = 0.0
            self._half_open_probe_in_flight = False

    def record_failure(self) -> None:
        """Record a failed SSR render and trip the circuit open when the threshold or probe fails."""
        with self._lock:
            self._failure_count += 1
            if self._state is CircuitState.HALF_OPEN or self._failure_count >= self._failure_threshold:
                self._state = CircuitState.OPEN
                self._opened_at = self._clock()
                self._half_open_probe_in_flight = False

    def reset(self) -> None:
        """Reset the circuit breaker back to its clean CLOSED state."""
        with self._lock:
            self._state = CircuitState.CLOSED
            self._failure_count = 0
            self._opened_at = 0.0
            self._half_open_probe_in_flight = False

    def __enter__(self) -> Self:
        """Acquire circuit breaker permission for a synchronous render block."""
        if not self.allow_request():
            raise CircuitBreakerOpenError(retry_after=self._remaining_cooldown())
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> Literal[False]:
        """Record success or failure on exit from a synchronous render block."""
        _ = (exc_val, exc_tb)
        if exc_type is None:
            self.record_success()
        else:
            self.record_failure()
        return False

    async def __aenter__(self) -> Self:
        """Acquire circuit breaker permission for an asynchronous render block."""
        if not self.allow_request():
            raise CircuitBreakerOpenError(retry_after=self._remaining_cooldown())
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> Literal[False]:
        """Record success or failure on exit from an asynchronous render block."""
        _ = (exc_val, exc_tb)
        if exc_type is None:
            self.record_success()
        else:
            self.record_failure()
        return False

    def _effective_state_locked(self) -> CircuitState:
        """Compute current state while holding ``self._lock``."""
        if self._state is CircuitState.OPEN and self._clock() - self._opened_at >= self._reset_timeout:
            return CircuitState.HALF_OPEN
        return self._state

    def _remaining_cooldown(self) -> float | None:
        """Compute remaining cooldown seconds while open, or None when not open."""
        with self._lock:
            if self._state is not CircuitState.OPEN:
                return None
            remaining = self._reset_timeout - (self._clock() - self._opened_at)
            return max(0.0, remaining)
