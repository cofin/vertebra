"""Shared async helper utilities for awaitables and stream cleanup."""

from __future__ import annotations

import contextlib
import inspect
from collections.abc import Awaitable
from typing import Any, cast, overload

__all__ = ("aclose_quietly", "maybe_await")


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
