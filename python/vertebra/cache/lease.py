"""Time-limited revision claim leases over atomic cache ``add`` operations."""

from typing import Protocol, runtime_checkable

__all__ = (
    "CLAIM_LEASE_S",
    "CLAIM_WRITE_WINDOW_S",
    "AsyncLeaseStore",
    "claim_revision",
)

CLAIM_LEASE_S = 5.0
"""Seconds a revision claim is held before another writer can claim the same revision."""
CLAIM_WRITE_WINDOW_S = CLAIM_LEASE_S / 2
"""Seconds after it starts a claim within which the winner may issue its record write."""


@runtime_checkable
class AsyncLeaseStore(Protocol):
    """Minimal async key-value store supporting atomic insert-if-absent with TTL."""

    async def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        """Store ``value`` at ``key`` only when absent, expiring after ``ttl`` seconds."""
        ...


async def claim_revision(store: AsyncLeaseStore, key: str, revision: int, *, ttl: float) -> bool:
    """Lease the right to write ``revision`` of the record at ``key``.

    The claim is one atomic ``add`` of a key that lives ``min(ttl, CLAIM_LEASE_S)`` seconds,
    so one caller holds a revision at a time and a claim whose holder stopped before writing
    is free again once the lease lapses. The store has no conditional write, so the holder
    keeps a lapsed lease from overwriting newer state by following these steps:

    1. Read a clock, then call this function. The lease is held for ``CLAIM_LEASE_S`` seconds
       from that reading, which is never later than the moment the store set the key.
    2. On ``True``, read the record again. A stored revision other than ``revision - 1`` means
       an earlier holder already wrote this revision and its lease lapsed: do not write, and
       start over from the stored record.
    3. Issue the write only while less than ``CLAIM_WRITE_WINDOW_S`` seconds have passed since
       the reading in step 1. Past that, do not write, and start over.
    4. When the write returns less than ``CLAIM_LEASE_S`` seconds after the reading, it landed
       while the claim was held and no other writer stored this revision. When it returns
       later, start over and apply the change to the stored record again.

    Two holders can store the same revision only when a single write call stays in flight
    longer than ``CLAIM_LEASE_S - CLAIM_WRITE_WINDOW_S`` seconds.

    Args:
        store: Async key-value store holding the record and supporting atomic ``add``.
        key: Key of the record.
        revision: Revision the caller wants to write, one above the revision it read.
        ttl: Remaining lifetime of the record in seconds; the claim never outlives it.

    Returns:
        ``True`` when this caller holds the lease, ``False`` while another caller holds it.
    """
    return await store.add(f"{key}:rev:{revision}", b"1", ttl=min(ttl, CLAIM_LEASE_S))
