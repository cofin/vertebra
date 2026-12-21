"""Shared sync-to-async coroutine bridge with a bounded lazily initialized worker pool."""

import asyncio
import atexit
import concurrent.futures
import contextvars
import threading
from typing import TYPE_CHECKING, Any

from vertebra.utils.concurrency import run_async

if TYPE_CHECKING:
    from collections.abc import Coroutine

__all__ = (
    "run_coro_sync",
    "shutdown_sync_bridge_pool",
)

_POOL_MAX_WORKERS: int = 4
_EMPTY_CONTEXT = contextvars.Context()
_pool_lock = threading.Lock()
_bridge_pool: concurrent.futures.ThreadPoolExecutor | None = None
_atexit_registered: bool = False
_worker_state = threading.local()
_in_bridge_var: contextvars.ContextVar[bool] = contextvars.ContextVar("vertebra_in_sync_bridge", default=False)


def run_coro_sync[T](coro: "Coroutine[Any, Any, T]") -> T:
    """Execute ``coro`` synchronously, propagating the caller's ``contextvars.Context``.

    When called outside a running event loop, ``coro`` executes directly on the current
    thread. Inside a running loop, top-level calls reuse a bounded worker pool whose
    threads are spawned under an empty base context to avoid retaining or leaking the
    spawning request's context on free-threaded Python. Re-entrant calls originating
    from a bridge worker execute on a dedicated thread to prevent pool exhaustion
    deadlocks, and ``coro`` is closed whenever submission fails or is cancelled before
    execution begins.
    """
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return run_async(coro)
    ctx = contextvars.copy_context()
    if getattr(_worker_state, "in_bridge", False) or _in_bridge_var.get():
        return _run_on_dedicated_thread(ctx, coro)
    try:
        with _pool_lock:
            pool = _get_or_create_pool_locked()
            future: concurrent.futures.Future[T] = _EMPTY_CONTEXT.run(_submit_in_context, pool, ctx, coro)
    except BaseException:
        coro.close()
        raise
    try:
        return future.result()
    except concurrent.futures.CancelledError:
        if future.cancelled():
            coro.close()
        raise


def shutdown_sync_bridge_pool() -> None:
    """Shut down the shared sync-bridge executor without blocking interpreter exit."""
    global _atexit_registered, _bridge_pool
    with _pool_lock:
        pool = _bridge_pool
        _bridge_pool = None
        if _atexit_registered:
            atexit.unregister(shutdown_sync_bridge_pool)
            _atexit_registered = False
    if pool is not None:
        pool.shutdown(wait=False, cancel_futures=True)


def _run_in_bridge[T](coro: "Coroutine[Any, Any, T]") -> T:
    """Execute ``coro`` while marking the active thread and context as inside the sync bridge."""
    prev_thread_flag = bool(getattr(_worker_state, "in_bridge", False))
    _worker_state.in_bridge = True
    token = _in_bridge_var.set(True)
    try:
        return run_async(coro)
    finally:
        _in_bridge_var.reset(token)
        _worker_state.in_bridge = prev_thread_flag


def _run_with_context[T](ctx: contextvars.Context, coro: "Coroutine[Any, Any, T]") -> T:
    """Run ``_run_in_bridge`` inside ``ctx``."""
    return ctx.run(_run_in_bridge, coro)


def _submit_in_context[T](
    executor: concurrent.futures.ThreadPoolExecutor,
    ctx: contextvars.Context,
    coro: "Coroutine[Any, Any, T]",
) -> concurrent.futures.Future[T]:
    """Submit ``coro`` to ``executor`` bound to ``ctx``."""
    return executor.submit(_run_with_context, ctx, coro)


def _run_on_dedicated_thread[T](ctx: contextvars.Context, coro: "Coroutine[Any, Any, T]") -> T:
    """Run a re-entrant ``coro`` on a fresh worker thread and propagate its outcome."""
    with concurrent.futures.ThreadPoolExecutor(
        max_workers=1,
        thread_name_prefix="vertebra-sync-bridge-nested",
    ) as executor:
        try:
            future: concurrent.futures.Future[T] = contextvars.Context().run(_submit_in_context, executor, ctx, coro)
        except BaseException:
            coro.close()
            raise
        try:
            return future.result()
        except concurrent.futures.CancelledError:
            if future.cancelled():
                coro.close()
            raise


def _get_or_create_pool_locked() -> concurrent.futures.ThreadPoolExecutor:
    """Return or lazily construct the shared bridge executor while holding ``_pool_lock``."""
    global _atexit_registered, _bridge_pool
    if _bridge_pool is None:
        _bridge_pool = concurrent.futures.ThreadPoolExecutor(
            max_workers=_POOL_MAX_WORKERS,
            thread_name_prefix="vertebra-sync-bridge",
        )
        if not _atexit_registered:
            atexit.register(shutdown_sync_bridge_pool)
            _atexit_registered = True
    return _bridge_pool
