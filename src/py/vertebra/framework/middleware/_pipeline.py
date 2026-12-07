"""Outer-to-inner middleware chain compiler with zero overhead when empty."""

from __future__ import annotations

import inspect
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, cast

from vertebra.framework.middleware._types import MiddlewareCallable, NextHandler
from vertebra.utils.type_guards import is_coroutine_callable

if TYPE_CHECKING:
    from vertebra._vertebra import Request, Response

__all__ = ("compile_middleware_chain",)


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

        async def _invoke_async(
            request: Request,
            _mw: Any = middleware,
            _next: NextHandler = call_next,
        ) -> Response:
            return cast("Response", await _mw(request, _next))

        return _invoke_async

    async def _invoke_sync_or_async(
        request: Request,
        _mw: Any = middleware,
        _next: NextHandler = call_next,
    ) -> Response:
        result = _mw(request, _next)
        if inspect.isawaitable(result):
            return cast("Response", await result)
        return cast("Response", result)

    return _invoke_sync_or_async
