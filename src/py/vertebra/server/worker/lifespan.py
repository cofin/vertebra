"""Share application lifespans across worker threads."""

import asyncio
import threading
from collections.abc import Coroutine, Generator
from contextlib import ExitStack, contextmanager
from typing import TYPE_CHECKING, Any

from vertebra.extensions.litestar.plugin import enter_litestar_server_lifespan
from vertebra.framework.app import Vertebra
from vertebra.server.loops import EventLoopPool
from vertebra.server.protocols.asgi.runner import AsgiLifespan
from vertebra.utils.module_loader import import_optional

if TYPE_CHECKING:
    pass

__all__ = ("_enter_shared_lifespan",)


class _SharedLifespanLoop:
    """Process-wide refcounted background event loop shared by multi-worker lifespans."""

    __slots__ = ("_lock", "_pool", "_refcount")

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._pool: EventLoopPool | None = None
        self._refcount = 0

    def acquire(self) -> asyncio.AbstractEventLoop:
        """Increment the reference count and return the live shared lifespan event loop."""
        with self._lock:
            if self._pool is None:
                self._pool = EventLoopPool(size=1, inline_single_loop=False)
            self._refcount += 1
            return self._pool.primary_loop

    def release(self) -> None:
        """Decrement the reference count and stop the loop pool once the last user exits."""
        pool_to_stop: EventLoopPool | None = None
        with self._lock:
            self._refcount -= 1
            if self._refcount <= 0:
                self._refcount = 0
                pool_to_stop = self._pool
                self._pool = None
        if pool_to_stop is not None:
            pool_to_stop.stop()


class _SharedLifespanEntry:
    """Reference-counted holder ensuring a shared app enters its lifespan once across threads."""

    __slots__ = ("lock", "refcount", "stack", "startup_error", "state")

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.refcount = 0
        self.stack: ExitStack | None = None
        self.startup_error: BaseException | None = None
        self.state: dict[str, Any] = {}


_SHARED_LIFESPAN_LOOP = _SharedLifespanLoop()
_SHARED_LIFESPANS_LOCK = threading.Lock()
_SHARED_LIFESPANS: dict[int, _SharedLifespanEntry] = {}


@contextmanager
def _enter_vertebra_lifespan(
    app: Vertebra,
    *,
    loop: asyncio.AbstractEventLoop,
    owned_loop: bool = False,
) -> Generator[dict[str, Any]]:
    """Run ``app.startup()`` on ``loop`` and ``app.shutdown()`` on exit.

    When ``owned_loop`` is ``False``, ``loop`` belongs to the entering thread's worker pool, so a
    different exiting thread runs ``app.shutdown()`` on a fresh loop instead of racing with the
    starter thread stopping its own loop.
    """
    owner_thread = threading.get_ident()
    _run_on_loop(app.startup(), loop)
    try:
        yield {}
    finally:
        if not owned_loop and threading.get_ident() != owner_thread:
            asyncio.run(app.shutdown())
        else:
            _run_on_loop(app.shutdown(), loop)


def _run_on_loop(coro: Coroutine[Any, Any, None], loop: asyncio.AbstractEventLoop) -> None:
    """Run ``coro`` to completion on ``loop`` from outside it, or on a new loop once ``loop`` is closed."""
    if loop.is_closed():
        asyncio.run(coro)
    elif loop.is_running():
        asyncio.run_coroutine_threadsafe(coro, loop).result()
    else:
        loop.run_until_complete(coro)


@contextmanager
def _enter_shared_lifespan(app_obj: Any, *, loop: asyncio.AbstractEventLoop | None) -> Generator[dict[str, Any]]:
    """Enter an app's lifespan once per shared ``app_obj`` identity.

    ``Vertebra`` apps run ``startup()`` and ``shutdown()``; other apps enter their Litestar,
    FastAPI, and ASGI lifespans. When ``loop`` is ``None``, a process-wide refcounted background
    loop owns the lifespan so individual worker pools can stop in any order without racing.
    """
    app_key = id(app_obj)
    with _SHARED_LIFESPANS_LOCK:
        entry = _SHARED_LIFESPANS.get(app_key)
        if entry is None:
            entry = _SharedLifespanEntry()
            _SHARED_LIFESPANS[app_key] = entry
        entry.refcount += 1

    acquired = False
    try:
        with entry.lock:
            if entry.startup_error is not None:
                raise entry.startup_error
            if entry.stack is None:
                stack = ExitStack()
                try:
                    if loop is None:
                        owned_loop = True
                        active_loop = _SHARED_LIFESPAN_LOOP.acquire()
                        stack.callback(_SHARED_LIFESPAN_LOOP.release)
                    else:
                        owned_loop = False
                        active_loop = loop
                    if isinstance(app_obj, Vertebra):
                        state = stack.enter_context(
                            _enter_vertebra_lifespan(app_obj, loop=active_loop, owned_loop=owned_loop)
                        )
                    else:
                        state = _enter_asgi_lifespans(stack, app_obj, loop=active_loop)
                except BaseException as exc:
                    entry.startup_error = exc
                    stack.close()
                    raise
                entry.stack = stack
                entry.state = state
            shared_state = entry.state
            acquired = True
        yield shared_state
    finally:
        stack_to_close: ExitStack | None = None
        with _SHARED_LIFESPANS_LOCK:
            entry.refcount -= 1
            if entry.refcount <= 0:
                _SHARED_LIFESPANS.pop(app_key, None)
                if acquired:
                    stack_to_close = entry.stack
                    entry.stack = None
        if stack_to_close is not None:
            with entry.lock:
                stack_to_close.close()


def _enter_asgi_lifespans(stack: ExitStack, app_obj: Any, *, loop: asyncio.AbstractEventLoop) -> dict[str, Any]:
    """Enter Litestar, FastAPI, and ASGI lifespans for ``app_obj`` on ``stack`` and return the ASGI state."""
    stack.enter_context(enter_litestar_server_lifespan(app_obj))
    fastapi_plugin_mod = import_optional("vertebra.extensions.fastapi.plugin")
    enter_fastapi: Any = getattr(fastapi_plugin_mod, "enter_fastapi_server_lifespan", None)
    if callable(enter_fastapi):
        fastapi_cm: Any = enter_fastapi(app_obj)
        stack.enter_context(fastapi_cm)
    return stack.enter_context(AsgiLifespan(app_obj, loop=loop))
