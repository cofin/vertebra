"""Shared broker lease acquisition, coordinate extraction, quarantine, and release helpers."""

from __future__ import annotations

import os
from collections.abc import Awaitable
from typing import TYPE_CHECKING, Any

from vertebra.db.driver import InterfaceError
from vertebra.extensions.broker import (
    AsyncSHMBrokerTransport,
    SyncBrokerLeaseSource,
    SyncSHMBrokerTransport,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.sync_tools import SyncPool
from vertebra.utils.type_guards import is_coroutine_callable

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
    if lease is None and next_generation is None:
        return 0, 0
    if isinstance(lease, tuple) and len(lease) >= 2:
        return int(lease[0]), int(lease[1])
    slot_idx = int(getattr(lease, "slot_idx", getattr(lease, "slot_index", 0)))
    if next_generation is not None:
        generation = int(getattr(lease, "generation", 0))
        if generation <= 0:
            generation = next_generation()
        return slot_idx, generation
    generation = int(getattr(lease, "generation", 1))
    return slot_idx, max(1, generation)


def acquire_lease(
    broker: Any,
    pool_name: str,
    worker_pid: int,
    *,
    required: bool = True,
) -> Any:
    """Acquire a broker lease synchronously via broker transport or lease contracts.

    Args:
        broker: Broker or transport instance to acquire from.
        pool_name: Logical pool or bind key name.
        worker_pid: Worker process ID; non-positive values fall back to ``os.getpid()``.
        required: When ``True``, raise ``ImproperConfigurationError`` if no sync
            acquisition contract is supported; otherwise return ``None``.

    Returns:
        Acquired lease object, coordinate tuple, or ``None`` when unsupported and
        ``required`` is ``False``.
    """
    pid = worker_pid if worker_pid > 0 else os.getpid()
    target = getattr(broker, "transport", broker)
    if isinstance(target, SyncSHMBrokerTransport):
        return target.acquire(bind_key=pool_name, worker_id=pid)
    if isinstance(target, AsyncSHMBrokerTransport):
        raise InterfaceError("AsyncSHMBrokerTransport cannot acquire leases synchronously; use SyncSHMBrokerTransport")
    acquire_lease_fn = getattr(broker, "acquire_lease", None)
    if callable(acquire_lease_fn):
        return acquire_lease_fn(pool_name=pool_name, worker_pid=pid)
    if isinstance(target, SyncBrokerLeaseSource):
        return target.acquire(bind_key=pool_name, worker_id=pid)
    if required:
        raise ImproperConfigurationError("Configured broker does not support synchronous lease acquisition")
    return None


async def acquire_lease_async(
    broker: Any,
    pool_name: str,
    worker_pid: int,
    *,
    required: bool = True,
) -> Any:
    """Acquire a broker lease asynchronously via broker transport or lease contracts.

    Args:
        broker: Broker or transport instance to acquire from.
        pool_name: Logical pool or bind key name.
        worker_pid: Worker process ID; non-positive values fall back to ``os.getpid()``.
        required: When ``True``, raise ``ImproperConfigurationError`` if no async
            acquisition contract is supported; otherwise return ``None``.

    Returns:
        Acquired lease object, coordinate tuple, or ``None`` when unsupported and
        ``required`` is ``False``.
    """
    pid = worker_pid if worker_pid > 0 else os.getpid()
    target = getattr(broker, "transport", broker)
    if isinstance(target, AsyncSHMBrokerTransport):
        return await target.acquire(bind_key=pool_name, worker_id=pid)
    if isinstance(target, SyncSHMBrokerTransport):
        return await SyncPool.default().submit_async(target.acquire, bind_key=pool_name, worker_id=pid)
    candidates: tuple[tuple[Any, dict[str, Any]], ...] = (
        (getattr(broker, "acquire_lease", None), {"pool_name": pool_name, "worker_pid": pid}),
        (getattr(target, "acquire", None), {"bind_key": pool_name, "worker_id": pid}),
    )
    for fn, call_kwargs in candidates:
        if callable(fn):
            return await _invoke_async_or_offload(fn, **call_kwargs)
    if required:
        raise ImproperConfigurationError("Configured broker does not support asynchronous lease acquisition")
    return None


def quarantine_lease(
    broker: Any,
    lease: Any,
    *,
    key: tuple[int, int] | None = None,
    ignore_invalid_state: bool = False,
) -> None:
    """Quarantine a lease or coordinate pair on broker synchronously without releasing it.

    Args:
        broker: Broker or transport instance owning the lease.
        lease: Lease object to quarantine, or ``None`` to fall back to ``key``.
        key: Optional ``(slot_idx, generation)`` coordinate pair used when ``lease`` is ``None``.
        ignore_invalid_state: Suppress ``RuntimeError`` containing
            ``"invalid lease state for operation"`` when already transitioned.
    """
    if lease is None and key is None:
        return
    if lease is not None and getattr(lease, "quarantined", False):
        return
    if broker is None:
        return
    target = getattr(broker, "transport", broker)
    lease_arg = lease if lease is not None else key
    if isinstance(target, AsyncSHMBrokerTransport):
        raise InterfaceError(
            "AsyncSHMBrokerTransport cannot quarantine leases synchronously; use SyncSHMBrokerTransport"
        )
    quarantine_fn = getattr(broker, "quarantine", None) or getattr(target, "quarantine", None)
    if callable(quarantine_fn) and not is_coroutine_callable(quarantine_fn):
        try:
            quarantine_fn(lease_arg)
        except RuntimeError as exc:
            if not ignore_invalid_state or "invalid lease state for operation" not in str(exc):
                raise


async def quarantine_lease_async(
    broker: Any,
    lease: Any,
    *,
    key: tuple[int, int] | None = None,
    ignore_invalid_state: bool = False,
) -> None:
    """Quarantine a lease or coordinate pair on broker asynchronously without releasing it.

    Args:
        broker: Broker or transport instance owning the lease.
        lease: Lease object to quarantine, or ``None`` to fall back to ``key``.
        key: Optional ``(slot_idx, generation)`` coordinate pair used when ``lease`` is ``None``.
        ignore_invalid_state: Suppress ``RuntimeError`` containing
            ``"invalid lease state for operation"`` when already transitioned.
    """
    if lease is None and key is None:
        return
    if lease is not None and getattr(lease, "quarantined", False):
        return
    if broker is None:
        return
    target = getattr(broker, "transport", broker)
    lease_arg = lease if lease is not None else key
    quarantine_fn = getattr(broker, "quarantine", None) or getattr(target, "quarantine", None)
    if callable(quarantine_fn):
        try:
            await _invoke_async_or_offload(quarantine_fn, lease_arg)
        except RuntimeError as exc:
            if not ignore_invalid_state or "invalid lease state for operation" not in str(exc):
                raise


def release_lease(
    broker: Any,
    lease: Any,
    *,
    slot_idx: int,
    generation: int,
    in_tx: bool = False,
) -> None:
    """Release a broker lease back to broker synchronously.

    Args:
        broker: Broker or transport instance owning the lease.
        lease: Lease handle to release; no-op when ``None`` or already quarantined.
        slot_idx: Fallback slot index for coordinate-based release hooks.
        generation: Fallback lease generation for coordinate-based release hooks.
        in_tx: Transaction state flag forwarded to ``broker.release_lease``.
    """
    if lease is None or getattr(lease, "quarantined", False):
        return
    lease_release_sync = getattr(lease, "release_sync", None)
    if callable(lease_release_sync):
        lease_release_sync()
        return
    if hasattr(lease, "release") and callable(lease.release) and not is_coroutine_callable(lease.release):
        lease.release()
        return
    if broker is None:
        return
    release_lease_fn = getattr(broker, "release_lease", None)
    if callable(release_lease_fn):
        release_lease_fn(slot_idx, generation, in_tx=in_tx)
        return
    target = getattr(broker, "transport", broker)
    if isinstance(target, AsyncSHMBrokerTransport):
        raise InterfaceError(
            "AsyncSHMBrokerTransport cannot release leases synchronously without a lease.release_sync() handle"
        )
    release_fn = getattr(target, "release", None)
    if callable(release_fn) and not is_coroutine_callable(release_fn):
        release_fn(f"{slot_idx}:{generation}")


async def release_lease_async(
    broker: Any,
    lease: Any,
    *,
    slot_idx: int,
    generation: int,
    in_tx: bool = False,
) -> None:
    """Release a broker lease back to broker asynchronously.

    Args:
        broker: Broker or transport instance owning the lease.
        lease: Lease handle to release; no-op when ``None`` or already quarantined.
        slot_idx: Fallback slot index for coordinate-based release hooks.
        generation: Fallback lease generation for coordinate-based release hooks.
        in_tx: Transaction state flag forwarded to ``broker.release_lease``.
    """
    if lease is None or getattr(lease, "quarantined", False):
        return
    if hasattr(lease, "release") and callable(lease.release):
        await _invoke_async_or_offload(lease.release)
        return
    if broker is None:
        return
    release_lease_fn = getattr(broker, "release_lease", None)
    if callable(release_lease_fn):
        await _invoke_async_or_offload(release_lease_fn, slot_idx, generation, in_tx=in_tx)
        return
    target = getattr(broker, "transport", broker)
    release_fn = getattr(target, "release", None)
    if callable(release_fn):
        await _invoke_async_or_offload(release_fn, f"{slot_idx}:{generation}")


async def _invoke_async_or_offload(fn: Any, *args: Any, **kwargs: Any) -> Any:
    """Invoke a coroutine callable directly or offload a synchronous callable onto SyncPool."""
    if is_coroutine_callable(fn):
        return await fn(*args, **kwargs)
    res = await SyncPool.default().submit_async(fn, *args, **kwargs)
    return await res if isinstance(res, Awaitable) else res
