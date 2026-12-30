"""Event loop backend discovery, pluggable factories, and eager task factory primitives."""

import asyncio
import logging
import os
import sys
import sysconfig
import threading
from collections.abc import Callable, Coroutine
from contextlib import suppress
from enum import StrEnum
from typing import Any, Literal

import msgspec

from vertebra.utils.module_loader import import_optional

__all__ = (
    "LOOP_BACKEND_CHOICES",
    "LoopBackend",
    "LoopBackendSpec",
    "create_event_loop",
    "create_runner",
    "is_free_threaded",
    "register_loop_backend",
    "resolve_loop_backend",
    "run_async",
    "running_loop_or_none",
    "should_start_eagerly",
    "unregister_loop_backend",
)

logger = logging.getLogger(__name__)


class LoopBackend(StrEnum):
    """Supported asyncio event loop backend implementations."""

    AUTO = "auto"
    UVLOOP = "uvloop"
    WINLOOP = "winloop"
    RLOOP = "rloop"
    ZUVLOOP = "zuvloop"
    ASYNCIO = "asyncio"


LOOP_BACKEND_CHOICES: tuple[str, ...] = tuple(backend.value for backend in LoopBackend)


class LoopBackendSpec(msgspec.Struct, frozen=True, gc=False):
    """Declarative specification for an optional event-loop backend module."""

    backend: LoopBackend | str
    """Target ``LoopBackend`` variant or custom backend identifier."""

    module_name: str
    """Importable module name checked against free-threaded quarantine and ``import_optional``."""

    platforms: Literal["all", "win32", "posix"] = "all"
    """Platform family considered during ``LoopBackend.AUTO`` discovery."""

    auto_discover: bool = True
    """Whether ``LoopBackend.AUTO`` evaluates this backend in priority order."""

    factory_attr: str = "new_event_loop"
    """Callable attribute on ``module_name`` returning a new ``asyncio.AbstractEventLoop``."""

    min_python: tuple[int, int] = (3, 12)
    """Minimum ``(major, minor)`` Python version required for this backend."""


_LOOP_BACKEND_SPECS: tuple[LoopBackendSpec, ...] = (
    LoopBackendSpec(backend=LoopBackend.WINLOOP, module_name="winloop", platforms="win32"),
    LoopBackendSpec(backend=LoopBackend.UVLOOP, module_name="uvloop", platforms="posix"),
    LoopBackendSpec(backend=LoopBackend.ZUVLOOP, module_name="zuvloop", platforms="all"),
    LoopBackendSpec(backend=LoopBackend.RLOOP, module_name="rloop", platforms="posix"),
)
_QUARANTINED_LOOP_MODULES: set[str] = set()
_REGISTRY_LOCK = threading.Lock()


def is_free_threaded() -> bool:
    """Return True when running on a free-threaded Python interpreter with the GIL disabled."""
    check = getattr(sys, "_is_gil_enabled", None)
    if callable(check):
        return not bool(check())
    return False


def register_loop_backend(spec: LoopBackendSpec, *, priority: int | None = None) -> None:
    """Register or replace an event-loop backend specification for auto-discovery and selection."""
    global _LOOP_BACKEND_SPECS
    key = _normalize_backend_key(spec.backend)
    with _REGISTRY_LOCK:
        specs = [item for item in _LOOP_BACKEND_SPECS if _normalize_backend_key(item.backend) != key]
        if priority is None:
            specs.append(spec)
        else:
            idx = max(0, min(priority, len(specs)))
            specs.insert(idx, spec)
        _LOOP_BACKEND_SPECS = tuple(specs)


def unregister_loop_backend(backend: LoopBackend | str) -> bool:
    """Remove a registered event-loop backend specification, returning True if it was present."""
    global _LOOP_BACKEND_SPECS
    key = _normalize_backend_key(backend)
    with _REGISTRY_LOCK:
        specs = [item for item in _LOOP_BACKEND_SPECS if _normalize_backend_key(item.backend) != key]
        if len(specs) == len(_LOOP_BACKEND_SPECS):
            return False
        _LOOP_BACKEND_SPECS = tuple(specs)
        return True


def resolve_loop_backend(
    backend: LoopBackend | str | None = None,
    *,
    quarantined_modules: frozenset[str] | tuple[str, ...] = frozenset(),
) -> LoopBackend:
    """Resolve the active built-in event loop backend honoring explicit overrides, env vars, and GIL quarantine."""
    raw = str(backend if backend is not None else os.environ.get("VERTEBRA_LOOP", "auto")).strip()
    lowered = raw.lower()
    if lowered == LoopBackend.ASYNCIO.value:
        return LoopBackend.ASYNCIO

    quarantined_prefixes = _collect_quarantined_prefixes(quarantined_modules)

    if lowered and lowered != LoopBackend.AUTO.value:
        if ":" in raw:
            return LoopBackend.AUTO
        spec = _find_spec_by_key(lowered)
        if spec is None:
            return LoopBackend.ASYNCIO
        if _resolve_spec_factory(spec, quarantined_prefixes) is None:
            return LoopBackend.ASYNCIO
        return spec.backend if isinstance(spec.backend, LoopBackend) else LoopBackend.AUTO

    spec_and_factory = _auto_discover_spec(quarantined_prefixes)
    if spec_and_factory is None:
        return LoopBackend.ASYNCIO
    discovered_spec, _ = spec_and_factory
    return discovered_spec.backend if isinstance(discovered_spec.backend, LoopBackend) else LoopBackend.AUTO


def create_event_loop(
    backend: LoopBackend | str | None = None,
    *,
    quarantined_modules: frozenset[str] | tuple[str, ...] = frozenset(),
) -> asyncio.AbstractEventLoop:
    """Create a high-performance event loop for the resolved LoopBackend or ``module:factory`` override."""
    raw = str(backend if backend is not None else os.environ.get("VERTEBRA_LOOP", "auto")).strip()
    lowered = raw.lower()
    quarantined_prefixes = _collect_quarantined_prefixes(quarantined_modules)
    loop: asyncio.AbstractEventLoop | None = None

    if lowered != LoopBackend.ASYNCIO.value:
        if ":" in raw:
            loop = _create_loop_from_factory_spec(raw, quarantined_prefixes)
        elif lowered and lowered != LoopBackend.AUTO.value:
            spec = _find_spec_by_key(lowered)
            if spec is not None:
                factory = _resolve_spec_factory(spec, quarantined_prefixes)
                if factory is not None:
                    loop = _call_loop_factory(factory)
        else:
            discovered = _auto_discover_spec(quarantined_prefixes)
            if discovered is not None:
                _, factory = discovered
                loop = _call_loop_factory(factory)

    if loop is None:
        loop = asyncio.new_event_loop()

    with suppress(AttributeError, NotImplementedError, TypeError):
        loop.set_task_factory(_eager_task_factory)
    return loop


def create_runner(
    *,
    backend: LoopBackend | str | None = None,
    debug: bool | None = None,
    quarantined_modules: frozenset[str] | tuple[str, ...] = frozenset(),
) -> asyncio.Runner:
    """Create an ``asyncio.Runner`` wired to ``create_event_loop``."""
    return asyncio.Runner(
        debug=debug,
        loop_factory=lambda: create_event_loop(backend, quarantined_modules=quarantined_modules),
    )


def run_async[T](
    coro: Coroutine[Any, Any, T],
    *,
    backend: LoopBackend | str | None = None,
    debug: bool | None = None,
    quarantined_modules: frozenset[str] | tuple[str, ...] = frozenset(),
) -> T:
    """Run ``coro`` to completion on a loop created by ``create_event_loop``."""
    return asyncio.run(
        coro,
        debug=debug,
        loop_factory=lambda: create_event_loop(backend, quarantined_modules=quarantined_modules),
    )


def running_loop_or_none() -> asyncio.AbstractEventLoop | None:
    """Return the active thread's running event loop, or ``None`` if no loop is running."""
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


def should_start_eagerly(coro: Any, eager_start: bool | None) -> bool:
    """Return True when a task should start eagerly, deferring third-party AnyIO TaskGroup wrappers."""
    if eager_start is False:
        return False
    if "anyio" not in sys.modules:
        return True
    code = getattr(coro, "cr_code", None)
    return not (code is not None and code.co_name == "_run_coro" and "anyio" in code.co_filename)


def _eager_task_factory(
    loop: asyncio.AbstractEventLoop,
    coro: Any,
    *,
    name: str | None = None,
    context: Any = None,
    eager_start: bool | None = None,
) -> asyncio.Task[Any]:
    """Create an eagerly started asyncio Task compatible with uvloop 0.23+ across Python 3.12-3.15."""
    if eager_start is False:
        start_eager = False
    elif "anyio" not in sys.modules:
        start_eager = True
    else:
        start_eager = should_start_eagerly(coro, eager_start)
    return asyncio.Task(
        coro,
        loop=loop,
        name=name,
        context=context,
        eager_start=start_eager,
    )


def _normalize_backend_key(backend: LoopBackend | str) -> str:
    return backend.value if isinstance(backend, LoopBackend) else str(backend).strip().lower()


def _find_spec_by_key(key: str) -> LoopBackendSpec | None:
    for spec in _LOOP_BACKEND_SPECS:
        if _normalize_backend_key(spec.backend) == key:
            return spec
    return None


def _auto_discover_spec(
    quarantined_prefixes: set[str],
) -> tuple[LoopBackendSpec, Callable[[], asyncio.AbstractEventLoop]] | None:
    active_platform: Literal["win32", "posix"] = "win32" if sys.platform == "win32" else "posix"
    for spec in _LOOP_BACKEND_SPECS:
        if spec.auto_discover and spec.platforms in {"all", active_platform}:
            factory = _resolve_spec_factory(spec, quarantined_prefixes)
            if factory is not None:
                return spec, factory
    return None


def _collect_quarantined_prefixes(quarantined_modules: frozenset[str] | tuple[str, ...]) -> set[str]:
    """Normalize explicit and ``VERTEBRA_QUARANTINED_LOOPS`` entries into lowercase module prefixes."""
    prefixes: set[str] = {mod.split("==", 1)[0].strip().lower() for mod in quarantined_modules if mod}
    env_quarantined = os.environ.get("VERTEBRA_QUARANTINED_LOOPS", "").strip()
    if env_quarantined:
        for token in env_quarantined.split(","):
            cleaned = token.split("==", 1)[0].strip().lower()
            if cleaned:
                prefixes.add(cleaned)
    return prefixes


def _is_strict_free_threading() -> bool:
    return os.environ.get("VERTEBRA_STRICT_FREE_THREADING", "0").strip().lower() in {"1", "true", "yes"}


def _load_loop_module(module_name: str, quarantined_prefixes: set[str]) -> Any:
    lowered_mod = module_name.lower()
    root_name = lowered_mod.split(".", 1)[0]
    if lowered_mod in quarantined_prefixes or root_name in quarantined_prefixes:
        return None
    strict_ft = _is_strict_free_threading()
    if strict_ft:
        with _REGISTRY_LOCK:
            if lowered_mod in _QUARANTINED_LOOP_MODULES or root_name in _QUARANTINED_LOOP_MODULES:
                return None
    ft_build = bool(sysconfig.get_config_var("Py_GIL_DISABLED"))
    was_free_threaded = is_free_threaded() if ft_build else False
    loop_mod = import_optional(module_name)
    if loop_mod is None:
        return None
    if ft_build and was_free_threaded and not is_free_threaded():
        with _REGISTRY_LOCK:
            _QUARANTINED_LOOP_MODULES.add(lowered_mod)
            _QUARANTINED_LOOP_MODULES.add(root_name)
        if strict_ft:
            logger.warning(
                "Event loop module %s re-enabled the CPython GIL on a free-threaded build; falling back",
                module_name,
            )
            return None
        logger.warning(
            "Event loop module %s re-enabled the CPython GIL on a free-threaded build",
            module_name,
        )
    return loop_mod


def _resolve_spec_factory(
    spec: LoopBackendSpec,
    quarantined_prefixes: set[str],
) -> Callable[[], asyncio.AbstractEventLoop] | None:
    """Return the callable loop factory for ``spec`` when supported, unquarantined, and importable."""
    if sys.version_info[:2] < spec.min_python:
        return None
    loop_mod = _load_loop_module(spec.module_name, quarantined_prefixes)
    if loop_mod is None:
        return None
    factory: Callable[[], asyncio.AbstractEventLoop] | None = getattr(loop_mod, spec.factory_attr, None)
    return factory if callable(factory) else None


def _call_loop_factory(factory: Callable[[], Any]) -> asyncio.AbstractEventLoop | None:
    loop = factory()
    return loop if isinstance(loop, asyncio.AbstractEventLoop) else None


def _create_loop_from_factory_spec(
    raw_spec: str,
    quarantined_prefixes: set[str],
) -> asyncio.AbstractEventLoop | None:
    module_name, _, attr_name = raw_spec.partition(":")
    module_name = module_name.strip()
    attr_name = attr_name.strip() or "new_event_loop"
    if not module_name:
        return None
    loop_mod = _load_loop_module(module_name, quarantined_prefixes)
    if loop_mod is None:
        return None
    factory = getattr(loop_mod, attr_name, None)
    if not callable(factory):
        return None
    return _call_loop_factory(factory)
