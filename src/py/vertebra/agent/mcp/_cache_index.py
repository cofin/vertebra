"""Append-only member index over the atomic calls of an asynchronous cache store."""

import time
from typing import TYPE_CHECKING

import msgspec

from vertebra.agent.core.cache_lease import CLAIM_LEASE_S, CLAIM_WRITE_WINDOW_S, claim_revision

if TYPE_CHECKING:
    from collections.abc import Callable

    from vertebra.cache import AsyncCacheStore

__all__ = ["CLAIM_LEASE_S", "CLAIM_WRITE_WINDOW_S", "CacheSlotIndex", "SlotPosition", "claim_revision"]

_MAX_BUCKETS = 64
_NAME_WILDCARDS = frozenset("*?[")
_READ_CHUNK = 128


class SlotPosition(msgspec.Struct, frozen=True, gc=False, array_like=True):
    """Location of one member: its time bucket and its slot number inside that bucket."""

    bucket: int
    slot: int


class CacheSlotIndex:
    """Time-bucketed member index whose writers never rewrite a shared value.

    Each append claims a slot number with one atomic ``incr`` and stores the member under
    its own key, so concurrent writers on separate workers keep every member. Members are
    hints: a caller confirms each one against the record it names.
    """

    __slots__ = ("_buckets", "_clock", "_name", "_store", "_ttl", "_width")

    def __init__(
        self,
        store: "AsyncCacheStore",
        name: str,
        *,
        horizon_s: float,
        buckets: int = 16,
        clock: "Callable[[], float]" = time.time,
    ) -> None:
        """Bind the index to ``store`` under ``name``.

        Args:
            store: Cache store that holds the counters and member keys.
            name: Key namespace of this index, relative to the store's own key prefix.
            horizon_s: Seconds a member stays listed after it is appended.
            buckets: Number of time buckets the horizon is divided into.
            clock: Callable returning the current time in seconds.

        Raises:
            ValueError: When ``horizon_s`` is not positive, ``buckets`` is outside ``1..64``,
                or ``name`` is empty or contains ``*``, ``?``, or ``[``.
        """
        if not horizon_s > 0:
            msg = f"horizon_s must be positive, got {horizon_s!r}"
            raise ValueError(msg)
        if not 1 <= buckets <= _MAX_BUCKETS:
            msg = f"buckets must be between 1 and {_MAX_BUCKETS}, got {buckets!r}"
            raise ValueError(msg)
        if not name or not _NAME_WILDCARDS.isdisjoint(name):
            msg = f"name must be non-empty and free of '*', '?', and '[', got {name!r}"
            raise ValueError(msg)
        self._store = store
        self._name = name
        self._buckets = buckets
        self._clock = clock
        self._width = horizon_s / buckets
        self._ttl = horizon_s + 2 * self._width

    async def append(self, member: str, *, at: float | None = None) -> SlotPosition:
        """Add ``member`` to the bucket of ``at`` seconds, the current time by default, and return its position."""
        bucket = self._current_bucket() if at is None else int(at // self._width)
        counter = f"{self._name}:{bucket}:n"
        slot = await self._store.incr(counter)
        if slot == 1:
            await self._store.touch(counter, ttl=self._ttl)
        await self._store.set(f"{self._name}:{bucket}:{slot}", member.encode("utf-8"), ttl=self._ttl)
        return SlotPosition(bucket, slot)

    async def members(
        self, *, after: SlotPosition | None = None, limit: int | None = None
    ) -> list[tuple[SlotPosition, str]]:
        """Return members newest first.

        Args:
            after: Position returned by an earlier page; only older members are returned.
            limit: Maximum number of members to return.

        Returns:
            Pairs of position and member. A slot whose member key is absent is skipped.
        """
        found: list[tuple[SlotPosition, str]] = []
        if limit is not None and limit <= 0:
            return found
        newest = self._current_bucket()
        oldest = newest - self._buckets - 1
        if after is not None:
            newest = min(newest, after.bucket)
        for bucket in range(newest, oldest - 1, -1):
            top = _parse_counter(await self._store.get(f"{self._name}:{bucket}:n"))
            if after is not None and bucket == after.bucket:
                top = min(top, after.slot - 1)
            while top > 0:
                wanted = _READ_CHUNK if limit is None else min(_READ_CHUNK, limit - len(found))
                bottom = max(0, top - wanted)
                keys = {slot: f"{self._name}:{bucket}:{slot}" for slot in range(top, bottom, -1)}
                values = await self._store.get_many(list(keys.values()))
                for slot, key in keys.items():
                    raw = values.get(key)
                    if raw is not None:
                        found.append((SlotPosition(bucket, slot), raw.decode("utf-8")))
                if limit is not None and len(found) >= limit:
                    return found
                top = bottom
        return found

    async def count(self) -> int:
        """Return appended members minus removed members over the horizon.

        The value can exceed the live count by the members of one bucket that expired
        before their bucket counter did.
        """
        newest = self._current_bucket()
        keys = [
            f"{self._name}:{bucket}:{suffix}"
            for bucket in range(newest, newest - self._buckets - 2, -1)
            for suffix in ("n", "x")
        ]
        values = await self._store.get_many(keys)
        total = 0
        for key, raw in values.items():
            total += _parse_counter(raw) if key.endswith(":n") else -_parse_counter(raw)
        return max(0, total)

    async def mark_removed(self, position: SlotPosition) -> None:
        """Record that the member at ``position`` no longer counts toward :meth:`count`."""
        counter = f"{self._name}:{position.bucket}:x"
        if await self._store.incr(counter) == 1:
            await self._store.touch(counter, ttl=self._ttl)

    def _current_bucket(self) -> int:
        return int(self._clock() // self._width)


def _parse_counter(raw: bytes | None) -> int:
    """Read a counter value, treating a missing, malformed, or negative one as zero."""
    if raw is None:
        return 0
    try:
        return max(0, int(raw))
    except ValueError:
        return 0
