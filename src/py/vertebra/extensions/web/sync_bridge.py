"""Shared sync-to-async coroutine bridge with a bounded lazily initialized worker pool."""

import asyncio
import atexit
import concurrent.futures
import inspect
import threading
from typing import TYPE_CHECKING, Any

from vertebra.utils.concurrency import run_async

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine

__all__ = (
    "call_maybe_async_sync",
    "run_coro_sync",
    "shutdown_sync_bridge_pool",
)

_POOL_MAX_WORKERS: int = 4
_pool_lock = threading.Lock()
_bridge_pool: concurrent.futures.ThreadPoolExecutor | None = None
_atexit_registered: bool = False


def run_coro_sync[T](coro: "Coroutine[Any, Any, T]") -> T:
    """Execute ``coro`` synchronously, reusing a shared bounded worker pool inside running loops."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return run_async(coro)
    pool = _get_or_create_pool()
    return pool.submit(run_async, coro).result()


def call_maybe_async_sync(fn: "Callable[..., Any]", *args: Any, **kwargs: Any) -> Any:
    """Invoke a sync or async callable synchronously using ``run_coro_sync`` when awaitable."""
    result = fn(*args, **kwargs)
    if not inspect.isawaitable(result):
        return result

    async def _await_result() -> Any:
        return await result

    return run_coro_sync(_await_result())


def shutdown_sync_bridge_pool() -> None:
    """Shut down the shared sync-bridge executor without blocking interpreter exit."""
    global _bridge_pool
    with _pool_lock:
        pool = _bridge_pool
        _bridge_pool = None
    if pool is not None:
        pool.shutdown(wait=False, cancel_futures=True)


def _get_or_create_pool() -> concurrent.futures.ThreadPoolExecutor:
    global _atexit_registered, _bridge_pool
    pool = _bridge_pool
    if pool is not None:
        return pool
    with _pool_lock:
        if _bridge_pool is None:
            _bridge_pool = concurrent.futures.ThreadPoolExecutor(
                max_workers=_POOL_MAX_WORKERS,
                thread_name_prefix="vertebra-sync-bridge",
            )
            if not _atexit_registered:
                atexit.register(shutdown_sync_bridge_pool)
                _atexit_registered = True
        return _bridge_pool
