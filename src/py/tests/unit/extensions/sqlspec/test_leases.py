"""Unit tests for SQLSpec broker lease helpers."""

import inspect
from typing import Any, Literal

import pytest

from vertebra.extensions.broker import SyncBrokerTransport
from vertebra.extensions.sqlspec import leases as leases_mod


class _StubSyncBroker(SyncBrokerTransport):
    """SyncBrokerTransport subclass recording acquire and quarantine calls without SHM."""

    def __init__(self) -> None:
        self.acquired: list[tuple[str, int]] = []
        self.quarantined: list[Any] = []

    def acquire(
        self,
        worker_id: int | None = None,
        timeout_ms: int | None = None,
        bind_key: str | None = None,
        timeout: float | None = None,
        partition: int | None = None,
        role: Literal["primary", "read"] | None = None,
        replica_name: str | None = None,
    ) -> Any:
        _ = (timeout_ms, timeout, partition, role, replica_name)
        self.acquired.append((bind_key or "default", 0 if worker_id is None else worker_id))
        return (3, 7)

    def quarantine(self, lease: Any) -> None:
        self.quarantined.append(lease)


class _SyncTeardownLease:
    """Custom lease exposing release_sync(), sync release(), and slot coordinates."""

    def __init__(self, *, quarantined: bool = False) -> None:
        self.slot_index = 4
        self.generation = 9
        self.quarantined = quarantined
        self.released_sync = 0
        self.released = 0

    def release_sync(self) -> None:
        self.released_sync += 1

    def release(self) -> None:
        self.released += 1


class _AsyncReleaseOnlyLease:
    """Custom lease exposing only an async release() coroutine."""

    def __init__(self) -> None:
        self.released = 0

    async def release(self) -> None:
        self.released += 1


class _DualReleaseLease:
    """Custom lease exposing both an async release() and a sync release_sync()."""

    def __init__(self) -> None:
        self.released_async = 0
        self.released_sync = 0

    async def release(self) -> None:
        self.released_async += 1

    def release_sync(self) -> None:
        self.released_sync += 1


async def test_sync_broker_transport_skips_iscoroutinefunction(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify SyncBrokerTransport dispatch in acquire and quarantine avoids inspect.iscoroutinefunction."""
    broker = _StubSyncBroker()

    def _forbid_iscoroutinefunction(_obj: Any) -> bool:
        raise AssertionError("inspect.iscoroutinefunction should not be called for SyncBrokerTransport")

    monkeypatch.setattr(inspect, "iscoroutinefunction", _forbid_iscoroutinefunction)
    lease = await leases_mod.acquire_lease_async(broker, "primary", 42)
    assert lease == (3, 7)
    assert broker.acquired == [("primary", 42)]

    await leases_mod.quarantine_lease_async(broker, lease)
    assert broker.quarantined == [(3, 7)]


def test_is_lease_quarantined_short_circuits_none_and_reads_flag() -> None:
    """Verify _is_lease_quarantined handles None directly and reads custom quarantined flags."""
    assert leases_mod._is_lease_quarantined(None) is False
    assert leases_mod._is_lease_quarantined(_SyncTeardownLease(quarantined=False)) is False
    assert leases_mod._is_lease_quarantined(_SyncTeardownLease(quarantined=True)) is True


def test_extract_lease_coords_reads_custom_lease_attributes() -> None:
    """Verify extract_lease_coords extracts slot_index and generation from custom leases."""
    lease = _SyncTeardownLease()
    assert leases_mod.extract_lease_coords(lease) == (4, 9)
    assert leases_mod.extract_lease_coords(None) == (0, 0)
    assert leases_mod.extract_lease_coords(object()) == (0, 1)


async def test_release_lease_async_handles_release_sync_and_async_release() -> None:
    """Verify release_lease_async prefers async release() over release_sync() and skips quarantined leases."""
    dual_lease = _DualReleaseLease()
    await leases_mod.release_lease_async(None, dual_lease, slot_idx=0, generation=1)
    assert dual_lease.released_async == 1
    assert dual_lease.released_sync == 0

    sync_lease = _SyncTeardownLease()
    await leases_mod.release_lease_async(None, sync_lease, slot_idx=0, generation=1)
    assert sync_lease.released_sync == 1
    assert sync_lease.released == 0

    quarantined_lease = _SyncTeardownLease(quarantined=True)
    await leases_mod.release_lease_async(None, quarantined_lease, slot_idx=0, generation=1)
    assert quarantined_lease.released_sync == 0

    async_lease = _AsyncReleaseOnlyLease()
    await leases_mod.release_lease_async(None, async_lease, slot_idx=0, generation=1)
    assert async_lease.released == 1
