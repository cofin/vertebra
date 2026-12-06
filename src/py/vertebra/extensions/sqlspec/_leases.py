"""Shared broker lease acquisition, coordinate extraction, quarantine, and release helpers."""

from __future__ import annotations

import os
from collections.abc import Awaitable
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from vertebra.db.driver import InterfaceError
from vertebra.extensions.broker import (
    AsyncBrokerLeaseSource,
    AsyncConnectionLease,
    AsyncSHMBrokerTransport,
    SyncBrokerLeaseSource,
    SyncConnectionLease,
    SyncSHMBrokerTransport,
)
from vertebra.utils.sync_tools import SyncPool

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = (
    "acquire_lease",
    "acquire_lease_async",
    "extract_lease_coords",
    "quarantine_lease",
    "quarantine_lease_async",
    "release_lease",
    "release_lease_async",
)


def extract_lease_coords(
    lease: Any,
    *,
    next_generation: Callable[[], int] | None = None,
) -> tuple[int, int]:
    """Extract ``(slot_idx, generation)`` from a broker lease object or tuple.

    Args:
        lease: Broker lease handle, coordinate tuple, or ``None``.
        next_generation: Optional generator callback invoked when an extracted
            generation is non-positive. When omitted, ``None`` leases yield
            ``(0, 0)`` and non-positive generations clamp to ``1``.

    Returns:
        A ``(slot_idx, generation)`` coordinate pair.
    """
    if lease is None:
        return (0, 0) if next_generation is None else (0, next_generation())
    if isinstance(lease, tuple) and len(lease) >= 2:
        return int(lease[0]), int(lease[1])
    if isinstance(lease, (SyncConnectionLease, AsyncConnectionLease, _HasSlotGeneration)):
        slot_idx = int(lease.slot_index)
        generation = int(lease.generation)
    else:
        slot_idx = 0
        generation = 0
    if next_generation is not None:
        if generation <= 0:
            generation = next_generation()
        return slot_idx, generation
    return slot_idx, max(1, generation)


def acquire_lease(
    broker: SyncBrokerLeaseSource | AsyncSHMBrokerTransport,
    pool_name: str,
    worker_pid: int,
    *,
    required: bool = True,
) -> Any:
    """Acquire a broker lease synchronously via ``SyncBrokerLeaseSource``.

    Args:
        broker: Synchronous broker lease source (or ``AsyncSHMBrokerTransport``,
            which fails fast with ``InterfaceError``).
        pool_name: Logical pool or bind key name.
        worker_pid: Worker process ID; non-positive values fall back to ``os.getpid()``.
        required: Retained for caller compatibility.

    Returns:
        Acquired lease object or coordinate tuple.
    """
    pid = worker_pid if worker_pid > 0 else os.getpid()
    if isinstance(broker, AsyncSHMBrokerTransport):
        raise InterfaceError("AsyncSHMBrokerTransport cannot acquire leases synchronously; use SyncSHMBrokerTransport")
    return broker.acquire(bind_key=pool_name, worker_id=pid)


async def acquire_lease_async(
    broker: AsyncBrokerLeaseSource | SyncBrokerLeaseSource,
    pool_name: str,
    worker_pid: int,
    *,
    required: bool = True,
) -> Any:
    """Acquire a broker lease asynchronously via ``AsyncBrokerLeaseSource`` or ``SyncBrokerLeaseSource``.

    Args:
        broker: Asynchronous or synchronous broker lease source.
        pool_name: Logical pool or bind key name.
        worker_pid: Worker process ID; non-positive values fall back to ``os.getpid()``.
        required: Retained for caller compatibility.

    Returns:
        Acquired lease object or coordinate tuple.
    """
    pid = worker_pid if worker_pid > 0 else os.getpid()
    if isinstance(broker, AsyncSHMBrokerTransport):
        return await broker.acquire(bind_key=pool_name, worker_id=pid)
    if isinstance(broker, SyncSHMBrokerTransport):
        return await SyncPool.default().submit_async(broker.acquire, bind_key=pool_name, worker_id=pid)
    res = await SyncPool.default().submit_async(broker.acquire, bind_key=pool_name, worker_id=pid)
    return await res if isinstance(res, Awaitable) else res


def quarantine_lease(
    broker: SyncBrokerLeaseSource | AsyncSHMBrokerTransport | None,
    lease: Any,
    *,
    key: tuple[int, int] | None = None,
    ignore_invalid_state: bool = False,
) -> None:
    """Quarantine a lease or coordinate pair on broker synchronously without releasing it.

    Args:
        broker: Synchronous broker lease source owning the lease.
        lease: Lease object to quarantine, or ``None`` to fall back to ``key``.
        key: Optional ``(slot_idx, generation)`` coordinate pair used when ``lease`` is ``None``.
        ignore_invalid_state: Suppress ``RuntimeError`` containing
            ``"invalid lease state for operation"`` when already transitioned.
    """
    lease_arg = lease if lease is not None else key
    if lease_arg is None or _is_lease_quarantined(lease) or broker is None:
        return
    if isinstance(broker, AsyncSHMBrokerTransport):
        raise InterfaceError(
            "AsyncSHMBrokerTransport cannot quarantine leases synchronously; use SyncSHMBrokerTransport"
        )
    try:
        broker.quarantine(lease_arg)
    except RuntimeError as exc:
        if not ignore_invalid_state or "invalid lease state for operation" not in str(exc):
            raise


async def quarantine_lease_async(
    broker: AsyncBrokerLeaseSource | SyncBrokerLeaseSource | None,
    lease: Any,
    *,
    key: tuple[int, int] | None = None,
    ignore_invalid_state: bool = False,
) -> None:
    """Quarantine a lease or coordinate pair on broker asynchronously without releasing it.

    Args:
        broker: Asynchronous or synchronous broker lease source owning the lease.
        lease: Lease object to quarantine, or ``None`` to fall back to ``key``.
        key: Optional ``(slot_idx, generation)`` coordinate pair used when ``lease`` is ``None``.
        ignore_invalid_state: Suppress ``RuntimeError`` containing
            ``"invalid lease state for operation"`` when already transitioned.
    """
    lease_arg = lease if lease is not None else key
    if lease_arg is None or _is_lease_quarantined(lease) or broker is None:
        return
    try:
        if isinstance(broker, AsyncSHMBrokerTransport):
            await broker.quarantine(lease_arg)
        else:
            res = await SyncPool.default().submit_async(broker.quarantine, lease_arg)
            if isinstance(res, Awaitable):
                await res
    except RuntimeError as exc:
        if not ignore_invalid_state or "invalid lease state for operation" not in str(exc):
            raise


def release_lease(
    broker: SyncBrokerLeaseSource | AsyncSHMBrokerTransport | None,
    lease: Any,
    *,
    slot_idx: int,
    generation: int,
    in_tx: bool = False,
) -> None:
    """Release a broker lease back to broker synchronously.

    Args:
        broker: Synchronous broker lease source owning the lease.
        lease: Lease handle to release; no-op when ``None`` or already quarantined.
        slot_idx: Fallback slot index for transport release by coordinate.
        generation: Fallback lease generation for transport release by coordinate.
        in_tx: Retained for caller compatibility.
    """
    if lease is None or _is_lease_quarantined(lease):
        return
    if isinstance(lease, SyncConnectionLease):
        lease.release()
        return
    if isinstance(lease, AsyncConnectionLease):
        lease.release_sync()
        return
    if isinstance(lease, _SyncTeardownLease):
        lease.release_sync()
        return
    if isinstance(lease, _ReleasableLease):
        lease.release()
        return
    if broker is None:
        return
    if isinstance(broker, AsyncSHMBrokerTransport):
        raise InterfaceError(
            "AsyncSHMBrokerTransport cannot release leases synchronously without a lease.release_sync() handle"
        )
    if isinstance(broker, SyncSHMBrokerTransport):
        broker.release(f"{slot_idx}:{generation}")


async def release_lease_async(
    broker: AsyncBrokerLeaseSource | SyncBrokerLeaseSource | None,
    lease: Any,
    *,
    slot_idx: int,
    generation: int,
    in_tx: bool = False,
) -> None:
    """Release a broker lease back to broker asynchronously.

    Args:
        broker: Asynchronous or synchronous broker lease source owning the lease.
        lease: Lease handle to release; no-op when ``None`` or already quarantined.
        slot_idx: Fallback slot index for transport release by coordinate.
        generation: Fallback lease generation for transport release by coordinate.
        in_tx: Retained for caller compatibility.
    """
    if lease is None or _is_lease_quarantined(lease):
        return
    if isinstance(lease, AsyncConnectionLease):
        await lease.release()
        return
    if isinstance(lease, SyncConnectionLease):
        await SyncPool.default().submit_async(lease.release)
        return
    if isinstance(lease, _ReleasableLease):
        res = await SyncPool.default().submit_async(lease.release)
        if isinstance(res, Awaitable):
            await res
        return
    if broker is None:
        return
    if isinstance(broker, AsyncSHMBrokerTransport):
        await broker.release(f"{slot_idx}:{generation}")
        return
    if isinstance(broker, SyncSHMBrokerTransport):
        await SyncPool.default().submit_async(broker.release, f"{slot_idx}:{generation}")


@runtime_checkable
class _HasSlotGeneration(Protocol):
    """Structural contract for custom leases exposing slot and generation coordinates."""

    slot_index: int
    generation: int


@runtime_checkable
class _QuarantinableLease(Protocol):
    """Structural contract for custom leases exposing a ``quarantined`` state flag."""

    quarantined: bool


@runtime_checkable
class _SyncTeardownLease(Protocol):
    """Structural contract for custom leases exposing synchronous teardown via ``release_sync()``."""

    def release_sync(self) -> Any:
        """Release the lease synchronously."""


@runtime_checkable
class _ReleasableLease(Protocol):
    """Structural contract for custom leases exposing ``release()``."""

    def release(self) -> Any:
        """Release the lease."""


def _is_lease_quarantined(lease: Any) -> bool:
    """Return True when ``lease`` is already marked quarantined."""
    if isinstance(lease, (SyncConnectionLease, AsyncConnectionLease)):
        return lease.quarantined
    return isinstance(lease, _QuarantinableLease) and bool(lease.quarantined)
