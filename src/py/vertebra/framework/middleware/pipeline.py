"""Middleware protocol, type aliases, and outer-to-inner chain compiler."""

import inspect
import types
from collections.abc import Awaitable, Callable, Sequence
from typing import TYPE_CHECKING, Any, Final, Protocol, cast, runtime_checkable

from vertebra._vertebra import Response
from vertebra.utils.type_guards import is_coroutine_callable

if TYPE_CHECKING:
    from vertebra._vertebra import Request

_COROUTINE_TYPE: Final[type[Any]] = types.CoroutineType

__all__ = (
    "MiddlewareCallable",
    "MiddlewareInput",
    "MiddlewareProtocol",
    "NextHandler",
    "compile_middleware_chain",
)

type NextHandler = Callable[[Request], Awaitable[Response]]


@runtime_checkable
class MiddlewareProtocol(Protocol):
    """Protocol implemented by callable middleware objects wrapping a request pipeline."""

    def __call__(self, request: "Request", call_next: NextHandler) -> "Response | Awaitable[Response]":
        """Process ``request`` and optionally delegate to ``call_next``."""
        ...


type MiddlewareCallable = Callable[[Request, NextHandler], Response | Awaitable[Response]] | MiddlewareProtocol
type MiddlewareInput = Sequence[MiddlewareCallable] | None


def compile_middleware_chain(
    middlewares: Sequence[MiddlewareCallable],
    endpoint: NextHandler,
) -> NextHandler:
    """Compose ``middlewares`` outer-to-inner around ``endpoint``, returning ``endpoint`` directly when empty."""
    if not middlewares:
        return endpoint
    chain: NextHandler = endpoint
    for middleware in reversed(middlewares):
        chain = _wrap_middleware(middleware, chain)
    return chain


def _wrap_middleware(middleware: MiddlewareCallable, call_next: NextHandler) -> NextHandler:
    if is_coroutine_callable(middleware):

        def _invoke_async(
            request: "Request",
            _mw: Any = middleware,
            _next: NextHandler = call_next,
        ) -> "Awaitable[Response]":
            return cast("Awaitable[Response]", _mw(request, _next))

        return _invoke_async

    async def _invoke_sync_or_async(
        request: "Request",
        _mw: Any = middleware,
        _next: NextHandler = call_next,
    ) -> "Response":
        result = _mw(request, _next)
        result_type = type(result)
        if result_type is Response:
            return cast("Response", result)
        if result_type is _COROUTINE_TYPE or inspect.isawaitable(result):
            return cast("Response", await result)
        return cast("Response", result)

    return _invoke_sync_or_async
