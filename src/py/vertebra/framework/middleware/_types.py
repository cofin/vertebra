"""Protocol and type aliases for native Vertebra HTTP middleware."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    from vertebra._vertebra import Request, Response

__all__ = (
    "MiddlewareCallable",
    "MiddlewareInput",
    "MiddlewareProtocol",
    "NextHandler",
)

type NextHandler = Callable[[Request], Awaitable[Response]]


@runtime_checkable
class MiddlewareProtocol(Protocol):
    """Protocol implemented by callable middleware objects wrapping a request pipeline."""

    def __call__(self, request: Request, call_next: NextHandler) -> Response | Awaitable[Response]:
        """Process ``request`` and optionally delegate to ``call_next``."""
        ...


type MiddlewareCallable = Callable[[Request, NextHandler], Response | Awaitable[Response]] | MiddlewareProtocol
type MiddlewareInput = Sequence[MiddlewareCallable] | None
