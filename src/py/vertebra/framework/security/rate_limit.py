"""Native Rust-backed token-bucket rate limit guard."""

from __future__ import annotations

from vertebra import _vertebra

__all__ = ("RateLimitGuard",)


class RateLimitGuard:
    """Framework-neutral token-bucket rate limit guard backed by Rust ``_vertebra.RateLimiter``."""

    __slots__ = ("_capacity", "_max_keys", "_native", "_refill_rate")

    def __init__(
        self,
        capacity: int = 100,
        refill_rate: float = 10.0,
        *,
        max_keys: int = 65536,
    ) -> None:
        """Initialize the Rust-backed rate limit guard with capacity, refill rate, and bounded tracking."""
        if max_keys < 1:
            msg = "RateLimitGuard.max_keys must be at least 1"
            raise ValueError(msg)
        self._capacity = max(1, int(capacity))
        self._refill_rate = max(0.0, float(refill_rate))
        self._max_keys = int(max_keys)
        self._native = _vertebra.RateLimiter(self._capacity, self._refill_rate, self._max_keys)

    @property
    def capacity(self) -> int:
        """Maximum burst token bucket capacity (tokens, >= 1)."""
        return self._capacity

    @property
    def refill_rate(self) -> float:
        """Sustained token refill rate in tokens per second (>= 0.0)."""
        return self._refill_rate

    @property
    def max_keys(self) -> int:
        """Maximum number of tracked client keys retained by the native limiter (>= 1)."""
        return self._max_keys

    def allow(self, key: str = "default", tokens: int = 1) -> bool:
        """Return True if ``key`` has at least ``tokens`` available and consume them."""
        requested = max(1, int(tokens))
        return bool(self._native.acquire(key, requested))

    def remaining(self, key: str = "default") -> int:
        """Return the integer number of tokens currently available for ``key``."""
        return int(self._native.remaining(key))

    def reset_after(self, key: str = "default", tokens: int = 1) -> float:
        """Return seconds until ``tokens`` are available for ``key``, or ``inf`` when refill is disabled."""
        return float(self._native.reset_after(key, max(1, int(tokens))))
