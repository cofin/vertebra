"""Event loop backend discovery and eager task factory primitives."""

import asyncio
import os
import sys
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
    "resolve_loop_backend",
)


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

    backend: LoopBackend
    """Target ``LoopBackend`` enum variant."""

    module_name: str
    """Importable module name checked against free-threaded quarantine and ``import_optional``."""

    platforms: Literal["all", "win32", "posix"] = "all"
    """Platform family considered during ``LoopBackend.AUTO`` discovery."""

    auto_discover: bool = True
    """Whether ``LoopBackend.AUTO`` evaluates this backend in priority order."""


_LOOP_BACKEND_SPECS: tuple[LoopBackendSpec, ...] = (
    LoopBackendSpec(backend=LoopBackend.WINLOOP, module_name="winloop", platforms="win32"),
    LoopBackendSpec(backend=LoopBackend.UVLOOP, module_name="uvloop", platforms="posix"),
    LoopBackendSpec(backend=LoopBackend.ZUVLOOP, module_name="zuvloop", platforms="all"),
    LoopBackendSpec(backend=LoopBackend.RLOOP, module_name="rloop", platforms="posix"),
)
_LOOP_SPEC_BY_BACKEND: dict[LoopBackend, LoopBackendSpec] = {spec.backend: spec for spec in _LOOP_BACKEND_SPECS}


def resolve_loop_backend(
    backend: LoopBackend | str | None = None,
    *,
    quarantined_modules: frozenset[str] | tuple[str, ...] = frozenset(),
) -> LoopBackend:
    """Resolve the active event loop backend honoring explicit overrides, env vars, and GIL quarantine."""
    raw = str(backend if backend is not None else os.environ.get("VERTEBRA_LOOP", "auto")).strip().lower()
    try:
        requested = LoopBackend(raw) if raw else LoopBackend.AUTO
    except ValueError:
        requested = LoopBackend.AUTO

    if requested == LoopBackend.ASYNCIO:
        return LoopBackend.ASYNCIO

    quarantined_prefixes = _collect_quarantined_prefixes(quarantined_modules)

    if requested != LoopBackend.AUTO:
        spec = _LOOP_SPEC_BY_BACKEND.get(requested)
        if spec is not None and _is_backend_available(spec, quarantined_prefixes):
            return spec.backend
        return LoopBackend.ASYNCIO

    active_platform: Literal["win32", "posix"] = "win32" if sys.platform == "win32" else "posix"
    for spec in _LOOP_BACKEND_SPECS:
        if (
            spec.auto_discover
            and spec.platforms in {"all", active_platform}
            and _is_backend_available(spec, quarantined_prefixes)
        ):
            return spec.backend
    return LoopBackend.ASYNCIO


def create_event_loop(
    backend: LoopBackend | str | None = None,
    *,
    quarantined_modules: frozenset[str] | tuple[str, ...] = frozenset(),
) -> asyncio.AbstractEventLoop:
    """Create a high-performance event loop for the resolved LoopBackend."""
    resolved = resolve_loop_backend(backend, quarantined_modules=quarantined_modules)
    loop: asyncio.AbstractEventLoop | None = None
    spec = _LOOP_SPEC_BY_BACKEND.get(resolved)
    if spec is not None:
        loop_mod = import_optional(spec.module_name)
        if loop_mod is not None:
            loop = loop_mod.new_event_loop()

    if loop is None:
        loop = asyncio.new_event_loop()

    with suppress(AttributeError, NotImplementedError, TypeError):
        loop.set_task_factory(_eager_task_factory)
    return loop


def _should_start_eagerly(coro: Any, eager_start: bool | None) -> bool:
    """Return True when a task should start eagerly, deferring anyio TaskGroup wrappers."""
    if eager_start is False:
        return False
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
    return asyncio.Task(
        coro,
        loop=loop,
        name=name,
        context=context,
        eager_start=_should_start_eagerly(coro, eager_start),
    )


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


def _is_backend_available(spec: LoopBackendSpec, quarantined_prefixes: set[str]) -> bool:
    """Return True when ``spec.module_name`` is neither quarantined nor missing."""
    return spec.module_name not in quarantined_prefixes and import_optional(spec.module_name) is not None
