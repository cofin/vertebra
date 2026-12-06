"""Embedded HTTP/3 WebTransport session dispatch helpers."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Any

from vertebra._vertebra import (
    WebTransportSession,
    WebTransportStream,
)
from vertebra._vertebra import (
    register_webtransport_handler as _native_register_webtransport_handler,
)

__all__ = (
    "WebTransportDispatcher",
    "WebTransportHandler",
    "WebTransportSession",
    "WebTransportStream",
    "register_webtransport_handler",
)

type WebTransportHandler = Callable[[WebTransportSession], Awaitable[None]]

logger = logging.getLogger(__name__)


def register_webtransport_handler(
    handler: WebTransportHandler | None = None,
    *,
    loop: asyncio.AbstractEventLoop | None = None,
) -> None:
    """Register or clear the embedded Python WebTransport session handler.

    Args:
        handler: Async callable invoked with each accepted ``WebTransportSession``,
            or ``None`` to clear the active sink.
        loop: Target ``asyncio`` event loop. Defaults to the running event loop.
    """
    if handler is None:
        _native_register_webtransport_handler(None, None)
        return

    target_loop = loop if loop is not None else asyncio.get_running_loop()
    active_tasks: set[asyncio.Task[None]] = set()

    def _on_session(session: WebTransportSession) -> None:
        if target_loop.is_closed():
            return

        async def _run_handler() -> None:
            await handler(session)

        task: asyncio.Task[None] = target_loop.create_task(_run_handler())
        active_tasks.add(task)
        task.add_done_callback(active_tasks.discard)
        task.add_done_callback(_log_session_task_error)

    _native_register_webtransport_handler(_on_session, target_loop)


class WebTransportDispatcher:
    """Mutable route registry for embedded WebTransport session dispatch."""

    __slots__ = ("_fallback", "_routes")

    def __init__(self, *, fallback: WebTransportHandler | None = None) -> None:
        """Initialize an empty ``WebTransportDispatcher``.

        Args:
            fallback: Optional fallback handler when no registered path matches.
        """
        self._routes: dict[str, WebTransportHandler] = {}
        self._fallback = fallback

    def add_route(self, path: str, handler: WebTransportHandler) -> None:
        """Register ``handler`` for exact WebTransport CONNECT ``path``.

        Args:
            path: Exact request path without query string.
            handler: Async WebTransport session handler.
        """
        self._routes[path or "/"] = handler

    def route(self, path: str) -> Callable[[WebTransportHandler], WebTransportHandler]:
        """Decorate an async handler and register it for ``path``."""

        def _decorator(handler: WebTransportHandler) -> WebTransportHandler:
            self.add_route(path, handler)
            return handler

        return _decorator

    async def __call__(self, session: WebTransportSession) -> None:
        """Dispatch ``session`` to the matching route handler or close with 404."""
        target = self._routes.get(_strip_query(session.path), self._fallback)
        if target is None:
            await session.close(404, "Not Found")
            return
        await target(session)


def _strip_query(path: str) -> str:
    return path.split("?", 1)[0] or "/"


def _log_session_task_error(task: asyncio.Task[Any]) -> None:
    if task.cancelled():
        return
    exc = task.exception()
    if exc is not None:
        logger.error("WebTransport session handler failed", exc_info=exc)
