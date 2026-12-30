"""ASGI framework sync-handler threadpool bridge with automatic AnyIO worker-thread binding."""

import asyncio
import contextlib
import sys
from collections.abc import AsyncGenerator, Awaitable, Callable
from typing import Any, cast

from vertebra.utils.concurrency import run_sync, shield_cleanup

__all__ = (
    "run_asgi_sync",
    "sync_contextmanager_in_threadpool",
)

_MISSING: object = object()
_BRIDGE_UNRESOLVED: object = object()
_cached_bridge: tuple[Any, Any, Any, Any] | object | None = _BRIDGE_UNRESOLVED


async def run_asgi_sync[**P, R](
    fn: Callable[P, R],
    *args: P.args,
    **kwargs: P.kwargs,
) -> R:
    """Execute a synchronous ASGI framework callable off the event loop.

    When a host framework such as Starlette or FastAPI has already loaded ``anyio`` into
    ``sys.modules``, this binds AnyIO's worker-thread event-loop token automatically so
    user handlers can call ``anyio.from_thread.run()``, ``run_sync()``, and
    ``check_cancelled()`` without configuration while running on Vertebra's native pool.
    If a future AnyIO release removes ``claim_worker_thread``, execution falls back to
    ``starlette.concurrency.run_in_threadpool`` when loaded.
    """
    if sys.modules.get("anyio") is None:
        if not args and not kwargs:
            return await run_sync(cast("Callable[[], R]", fn))
        return await run_sync(_invoke_plain, fn, args, kwargs)

    bridge = _resolve_anyio_bridge()
    if bridge is not None:
        claim_worker_thread, backend_cls, threadlocals, sniffio_cvar = bridge
        loop = asyncio.get_running_loop()
        return await run_sync(
            _invoke_with_anyio_claim,
            fn,
            args,
            kwargs,
            loop,
            claim_worker_thread,
            backend_cls,
            threadlocals,
            sniffio_cvar,
        )

    starlette_conc = sys.modules.get("starlette.concurrency")
    starlette_runner = getattr(starlette_conc, "run_in_threadpool", None) if starlette_conc is not None else None
    if callable(starlette_runner):
        runner = cast("Callable[..., Awaitable[R]]", starlette_runner)
        return await runner(fn, *args, **kwargs)
    if not args and not kwargs:
        return await run_sync(cast("Callable[[], R]", fn))
    return await run_sync(_invoke_plain, fn, args, kwargs)


@contextlib.asynccontextmanager
async def sync_contextmanager_in_threadpool[T](
    sync_cm: contextlib.AbstractContextManager[T],
) -> AsyncGenerator[T]:
    """Enter a sync context manager off-loop and run its ``__exit__`` under cancellation shielding."""
    value = await run_asgi_sync(sync_cm.__enter__)
    try:
        yield value
    except BaseException as exc:
        suppressed = bool(
            await shield_cleanup(
                run_asgi_sync(sync_cm.__exit__, type(exc), exc, exc.__traceback__),
            )
        )
        if not suppressed:
            raise
    else:
        await shield_cleanup(run_asgi_sync(sync_cm.__exit__, None, None, None))


def _resolve_anyio_bridge() -> tuple[Any, Any, Any, Any] | None:
    global _cached_bridge
    if _cached_bridge is not _BRIDGE_UNRESOLVED:
        if _cached_bridge is None:
            return None
        cached = cast("tuple[Any, Any, Any, Any]", _cached_bridge)
        if cached[3] is None and "sniffio" in sys.modules:
            sniffio_mod = sys.modules.get("sniffio")
            sniffio_cvar = getattr(sniffio_mod, "current_async_library_cvar", None) if sniffio_mod is not None else None
            if sniffio_cvar is not None:
                cached = (cached[0], cached[1], cached[2], sniffio_cvar)
                _cached_bridge = cached
        return cached
    eventloop_mod = sys.modules.get("anyio._core._eventloop")
    if eventloop_mod is None:
        if "anyio._core._eventloop" in sys.modules:
            _cached_bridge = None
        return None
    claim_worker_thread = getattr(eventloop_mod, "claim_worker_thread", None)
    threadlocals = getattr(eventloop_mod, "threadlocals", None)
    backend_cls = None
    asyncio_backend_mod = sys.modules.get("anyio._backends._asyncio")
    if asyncio_backend_mod is not None:
        backend_cls = getattr(asyncio_backend_mod, "AsyncIOBackend", None)
    if backend_cls is None:
        get_async_backend = getattr(eventloop_mod, "get_async_backend", None)
        if callable(get_async_backend):
            with contextlib.suppress(Exception):
                backend_cls = get_async_backend("asyncio")
    if callable(claim_worker_thread) and threadlocals is not None and backend_cls is not None:
        sniffio_mod = sys.modules.get("sniffio")
        sniffio_cvar = getattr(sniffio_mod, "current_async_library_cvar", None) if sniffio_mod is not None else None
        resolved = (claim_worker_thread, backend_cls, threadlocals, sniffio_cvar)
        _cached_bridge = resolved
        return resolved
    _cached_bridge = None
    return None


def _invoke_plain[R](
    fn: Callable[..., R],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> R:
    if kwargs:
        return fn(*args, **kwargs)
    return fn(*args)


def _invoke_with_anyio_claim[R](
    fn: Callable[..., R],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    loop: asyncio.AbstractEventLoop,
    claim_worker_thread: Any,
    backend_cls: Any,
    threadlocals: Any,
    sniffio_cvar: Any,
) -> R:
    sniffio_token = sniffio_cvar.set(None) if sniffio_cvar is not None else None
    try:
        with claim_worker_thread(backend_cls, loop):
            prev_scope = getattr(threadlocals, "current_cancel_scope", _MISSING)
            threadlocals.current_cancel_scope = None
            try:
                return fn(*args, **kwargs)
            finally:
                if prev_scope is _MISSING:
                    with contextlib.suppress(AttributeError):
                        del threadlocals.current_cancel_scope
                else:
                    threadlocals.current_cancel_scope = prev_scope
    finally:
        if sniffio_cvar is not None and sniffio_token is not None:
            sniffio_cvar.reset(sniffio_token)
