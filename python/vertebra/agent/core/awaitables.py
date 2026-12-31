"""Shared async helper utilities for awaitables, stream cleanup, and provider capability inspection."""

import contextlib
import inspect
from collections.abc import Awaitable
from functools import lru_cache
from typing import Any, cast, overload

__all__ = (
    "aclose_quietly",
    "maybe_await",
    "provider_kwarg_caps",
)


@overload
async def maybe_await[T](value: Awaitable[T]) -> T: ...


@overload
async def maybe_await[T](value: T | Awaitable[T]) -> T: ...


async def maybe_await[T](value: T | Awaitable[T]) -> T:
    """Await ``value`` when it is awaitable, otherwise return it directly."""
    if inspect.isawaitable(value):
        return await value
    return value


async def aclose_quietly(stream: object) -> None:
    """Close an async stream via ``aclose()`` when callable, suppressing any error."""
    with contextlib.suppress(BaseException):
        aclose = getattr(stream, "aclose", None)
        if callable(aclose):
            await cast("Awaitable[Any]", aclose())


def provider_kwarg_caps(method: Any) -> tuple[bool, bool, bool]:
    """Return ``(accepts_context, accepts_generation_options, accepts_service_tier)`` for ``method``."""
    key = getattr(method, "__func__", method)
    try:
        return _cached_provider_kwarg_caps(key)
    except TypeError:
        signature = inspect.signature(method)
        params = signature.parameters
        if any(param.kind is inspect.Parameter.VAR_KEYWORD for param in params.values()):
            return True, True, True
        kw_kinds = (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
        return (
            "context" in params and params["context"].kind in kw_kinds,
            "generation_options" in params and params["generation_options"].kind in kw_kinds,
            "service_tier" in params and params["service_tier"].kind in kw_kinds,
        )


@lru_cache(maxsize=512)
def _cached_provider_kwarg_caps(target: Any) -> tuple[bool, bool, bool]:
    signature = inspect.signature(target)
    params = signature.parameters
    if any(param.kind is inspect.Parameter.VAR_KEYWORD for param in params.values()):
        return True, True, True
    kw_kinds = (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    return (
        "context" in params and params["context"].kind in kw_kinds,
        "generation_options" in params and params["generation_options"].kind in kw_kinds,
        "service_tier" in params and params["service_tier"].kind in kw_kinds,
    )
