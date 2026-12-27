"""Share application lifespans across worker threads."""

import asyncio
import importlib.metadata
import logging
import threading
from collections.abc import Callable, Coroutine, Generator
from contextlib import AbstractContextManager, ExitStack, contextmanager
from typing import Any, cast

from vertebra.framework.app import Vertebra
from vertebra.server.loops import EventLoopPool
from vertebra.server.protocols.asgi.runner import AsgiLifespan
from vertebra.utils.concurrency import run_async

__all__ = (
    "_enter_shared_lifespan",
    "iter_server_lifespan_hooks",
    "register_server_lifespan_hook",
    "unregister_server_lifespan_hook",
)

type ServerLifespanHook = Callable[[Any], AbstractContextManager[Any]]

logger = logging.getLogger(__name__)

_SERVER_LIFESPAN_HOOKS_GROUP = "vertebra.server.lifespan_hooks"
_SERVER_LIFESPAN_HOOKS_LOCK = threading.Lock()
_SERVER_LIFESPAN_HOOKS: dict[str, ServerLifespanHook] = {}
_UNREGISTERED_SERVER_LIFESPAN_HOOKS: set[str] = set()
_SERVER_LIFESPAN_EPS_LOCK = threading.Lock()
_SERVER_LIFESPAN_LOADED_GROUPS: set[str] = set()


def register_server_lifespan_hook(name: str, hook: ServerLifespanHook) -> None:
    """Register or replace a named server lifespan hook context manager factory."""
    with _SERVER_LIFESPAN_HOOKS_LOCK:
        _UNREGISTERED_SERVER_LIFESPAN_HOOKS.discard(name)
        _SERVER_LIFESPAN_HOOKS[name] = hook


def unregister_server_lifespan_hook(name: str) -> bool:
    """Remove a registered server lifespan hook by ``name``, returning True if present."""
    with _SERVER_LIFESPAN_HOOKS_LOCK:
        _UNREGISTERED_SERVER_LIFESPAN_HOOKS.add(name)
        return _SERVER_LIFESPAN_HOOKS.pop(name, None) is not None


def _ensure_entry_point_hooks_loaded() -> None:
    """Lazily load entry-point server lifespan hooks once per process."""
    if _SERVER_LIFESPAN_HOOKS_GROUP in _SERVER_LIFESPAN_LOADED_GROUPS:
        return
    with _SERVER_LIFESPAN_EPS_LOCK:
        if _SERVER_LIFESPAN_HOOKS_GROUP in _SERVER_LIFESPAN_LOADED_GROUPS:
            return
        try:
            eps = importlib.metadata.entry_points(group=_SERVER_LIFESPAN_HOOKS_GROUP)
        except ImportError:
            _SERVER_LIFESPAN_LOADED_GROUPS.add(_SERVER_LIFESPAN_HOOKS_GROUP)
            return
        loaded_hooks: list[tuple[str, ServerLifespanHook]] = []
        for ep in eps:
            try:
                candidate = ep.load()
            except ImportError:
                logger.debug("Skipping unavailable server lifespan hook %r", ep.name, exc_info=True)
                continue
            if callable(candidate):
                loaded_hooks.append((ep.name, cast("ServerLifespanHook", candidate)))
        with _SERVER_LIFESPAN_HOOKS_LOCK:
            for name, hook in loaded_hooks:
                if name not in _UNREGISTERED_SERVER_LIFESPAN_HOOKS and name not in _SERVER_LIFESPAN_HOOKS:
                    _SERVER_LIFESPAN_HOOKS[name] = hook
        _SERVER_LIFESPAN_LOADED_GROUPS.add(_SERVER_LIFESPAN_HOOKS_GROUP)


def iter_server_lifespan_hooks() -> tuple[ServerLifespanHook, ...]:
    """Return an immutable snapshot of registered server lifespan hooks."""
    _ensure_entry_point_hooks_loaded()
    with _SERVER_LIFESPAN_HOOKS_LOCK:
        return tuple(_SERVER_LIFESPAN_HOOKS.values())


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
                self._pool = EventLoopPool(size=1, inline_single_loop=False, task_naming=False)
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
            run_async(app.shutdown())
        else:
            _run_on_loop(app.shutdown(), loop)


def _run_on_loop(coro: Coroutine[Any, Any, None], loop: asyncio.AbstractEventLoop) -> None:
    """Run ``coro`` to completion on ``loop`` from outside it, or on a new loop once ``loop`` is closed."""
    if loop.is_closed():
        run_async(coro)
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
        yield shared_state
    finally:
        with _SHARED_LIFESPANS_LOCK:
            entry.refcount -= 1
            should_close = entry.refcount <= 0
        if should_close:
            with entry.lock:
                stack_to_close: ExitStack | None = None
                with _SHARED_LIFESPANS_LOCK:
                    if entry.refcount > 0:
                        should_close = False
                    else:
                        stack_to_close = entry.stack
                        entry.stack = None
                        entry.startup_error = None
                        entry.state = {}
                if should_close:
                    try:
                        if stack_to_close is not None:
                            stack_to_close.close()
                    finally:
                        with _SHARED_LIFESPANS_LOCK:
                            if entry.refcount <= 0 and _SHARED_LIFESPANS.get(app_key) is entry:
                                _SHARED_LIFESPANS.pop(app_key, None)


def _enter_asgi_lifespans(stack: ExitStack, app_obj: Any, *, loop: asyncio.AbstractEventLoop) -> dict[str, Any]:
    """Enter registered server lifespan hooks and ASGI lifespan for ``app_obj`` on ``stack``."""
    for hook in iter_server_lifespan_hooks():
        stack.enter_context(hook(app_obj))
    return stack.enter_context(AsgiLifespan(app_obj, loop=loop))
