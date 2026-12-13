"""Shared-memory wakeups and compare-and-swap operations for queue backends."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable

    from vertebra._vertebra import SharedQueue

__all__ = ("cas_delete_fenced_record", "cas_record_update", "drain_ring_wakeups", "emit_ring_wakeup")


def emit_ring_wakeup(ring: SharedQueue) -> None:
    """Signal a waiting worker even when the ring has no free slots."""
    try:
        ring.push(b"\x01")
    except OverflowError:
        ring.wake(False)


def drain_ring_wakeups(ring: SharedQueue) -> None:
    """Consume all pending wakeups."""
    while ring.pop() is not None:
        pass


def cas_record_update[T](
    ring: SharedQueue,
    rec_key: str,
    *,
    decode: Callable[[bytes], T],
    encode: Callable[[T], bytes],
    mutate: Callable[[T], bool],
    max_attempts: int = 4,
) -> T | None:
    """Apply a mutation to the latest record, retrying only concurrent writes.

    The mutator may run more than once. It must return False if ownership changed.
    """
    for _ in range(max_attempts):
        raw = ring.get_record(rec_key)
        if raw is None:
            return None
        record = decode(raw)
        if not mutate(record):
            return None
        if ring.cas_record(rec_key, raw, encode(record)):
            return record
    return None


def cas_delete_fenced_record(
    ring: SharedQueue,
    rec_key: str,
    *,
    matches: Callable[[bytes], bool] | None = None,
) -> bool:
    """Delete only the record version that passed the ownership check."""
    raw = ring.get_record(rec_key)
    if raw is None or (matches is not None and not matches(raw)):
        return False
    return ring.cas_record(rec_key, raw, None)
