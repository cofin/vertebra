"""Bounded in-memory storage whose entries leave in expiry order."""

import heapq
import threading
from collections.abc import Callable

__all__ = ("ExpiringStore",)


class ExpiringStore[K, V]:
    """Bounded mapping whose entries leave in expiry order."""

    __slots__ = ("_entries", "_heap", "_lock", "_max_entries", "_sequence")

    def __init__(self, *, max_entries: int | None = None) -> None:
        """Create an empty store.

        Args:
            max_entries: Largest number of live entries, or ``None`` for no limit.

        Raises:
            ValueError: If ``max_entries`` is zero or negative.
        """
        if max_entries is not None and max_entries <= 0:
            raise ValueError("Expiring store capacity must be positive")
        self._max_entries = max_entries
        self._entries: dict[K, tuple[float, V]] = {}
        self._heap: list[tuple[float, int, K]] = []
        self._sequence = 0
        self._lock = threading.Lock()

    def __len__(self) -> int:
        """Return the number of stored entries, including any not yet reclaimed."""
        with self._lock:
            return len(self._entries)

    def put(self, key: K, value: V, *, expires_at: float, now: float) -> bool:
        """Reclaim due entries, then insert a new one.

        Expiry records left behind by ``take`` are dropped once they outnumber the stored entries
        two to one, so memory stays proportional to the number of stored entries.

        Args:
            key: Identifier that must not already be stored.
            value: Value returned by a later ``take``.
            expires_at: Time from which the entry is no longer returned.
            now: Current time on the same clock as ``expires_at``.

        Returns:
            ``False`` when the key exists, the entry is already expired, or the store is full.
        """
        with self._lock:
            entries = self._entries
            heap = self._heap
            while heap and heap[0][0] <= now:
                expiry, _, due = heapq.heappop(heap)
                stored = entries.get(due)
                if stored is not None and stored[0] == expiry:
                    del entries[due]
            if (
                key in entries
                or expires_at <= now
                or (self._max_entries is not None and len(entries) >= self._max_entries)
            ):
                return False
            entries[key] = (expires_at, value)
            self._sequence += 1
            heapq.heappush(heap, (expires_at, self._sequence, key))
            if len(heap) > 2 * len(entries) + _STALE_RECORD_SLACK:
                heap[:] = [(stored[0], index, live) for index, (live, stored) in enumerate(entries.items())]
                heapq.heapify(heap)
                self._sequence = len(heap)
            return True

    def take(self, key: K, *, now: float, match: Callable[[V], bool] | None = None) -> V | None:
        """Remove and return a live entry.

        Args:
            key: Identifier passed to ``put``.
            now: Current time on the same clock as the entry's expiry.
            match: Predicate the value must satisfy; a rejected entry stays stored.

        Returns:
            The value, or ``None`` when the key is missing, expired, or rejected by ``match``.
        """
        with self._lock:
            stored = self._entries.get(key)
            if stored is None:
                return None
            expiry, value = stored
            if expiry <= now:
                del self._entries[key]
                return None
            if match is not None and not match(value):
                return None
            del self._entries[key]
            return value


_STALE_RECORD_SLACK = 16
