"""Portal provider for calling async functions from synchronous contexts.

Provides a persistent background thread with an event loop to execute async
operations from synchronous contexts with a single thread-safe wakeup per call.
"""

import asyncio
import atexit
import concurrent.futures
import logging
import math
import os
import threading
from collections.abc import Callable, Coroutine
from typing import Any, ClassVar

from vertebra.utils.concurrency._loops import create_event_loop

__all__ = ("Portal", "PortalProvider")

logger = logging.getLogger("vertebra.utils.concurrency.portal")

_DEFAULT_CALL_TIMEOUT_SECONDS: float = 300.0


class PortalProvider:
    """Manage a background thread with an event loop for async operations."""

    _default_provider: "ClassVar[PortalProvider | None]" = None
    _lock: ClassVar[threading.Lock] = threading.Lock()

    def __init__(self) -> None:
        """Initialize the PortalProvider."""
        self._state_lock = threading.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._loop_thread: threading.Thread | None = None
        self._ready_event: threading.Event = threading.Event()
        self._start_error: BaseException | None = None
        self._pid: int | None = None
        self._portal: Portal | None = None

    @property
    def portal(self) -> "Portal":
        """Return the portal instance for calling async functions."""
        portal = self._portal
        if portal is None:
            with self._state_lock:
                portal = self._portal
                if portal is None:
                    portal = Portal(self)
                    self._portal = portal
        return portal

    @property
    def is_running(self) -> bool:
        """Return True if the portal provider thread is running."""
        thread = self._loop_thread
        return thread is not None and thread.is_alive()

    @property
    def is_ready(self) -> bool:
        """Return True if the portal provider event loop is ready."""
        return self._ready_event.is_set()

    @property
    def loop(self) -> asyncio.AbstractEventLoop:
        """Return the running event loop."""
        with self._state_lock:
            loop = self._loop
            thread = self._loop_thread
        if loop is None or thread is None or not thread.is_alive():
            msg = "Portal provider not started. Call start() first."
            raise RuntimeError(msg)
        return loop

    @classmethod
    def default(cls) -> "Portal":
        """Return the default process-global Portal instance, creating it if needed."""
        current_pid = os.getpid()
        provider = cls._default_provider
        if provider is None or not provider.is_running or provider._pid != current_pid:
            with cls._lock:
                provider = cls._default_provider
                if provider is None or not provider.is_running or provider._pid != current_pid:
                    if provider is not None and provider.is_running:
                        provider.stop()
                    new_provider = cls()
                    new_provider.start()
                    atexit.register(new_provider.stop)
                    cls._default_provider = new_provider
                    provider = new_provider
        return provider.portal

    def start(self) -> None:
        """Start the background thread and event loop."""
        with self._state_lock:
            if self._loop_thread is not None and self._loop_thread.is_alive():
                return
            self._ready_event.clear()
            self._start_error = None
            thread = threading.Thread(
                target=self._run_event_loop,
                name="vertebra-portal-loop",
                daemon=True,
            )
            self._loop_thread = thread
            thread.start()

        self._ready_event.wait()
        start_error = self._consume_start_error()
        if start_error is not None:
            raise start_error
        with self._state_lock:
            self._pid = os.getpid()

    def stop(self) -> None:
        """Stop the background thread and event loop."""
        with self._state_lock:
            loop = self._loop
            thread = self._loop_thread
            if loop is None or thread is None:
                self._loop = None
                self._loop_thread = None
                self._ready_event.clear()
                self._pid = None
                return
            self._loop = None
            self._loop_thread = None
            self._ready_event.clear()
            self._pid = None

        if not loop.is_closed():
            try:
                loop.call_soon_threadsafe(loop.stop)
            except RuntimeError:
                logger.debug("Portal event loop already closed while stopping")
        thread.join(timeout=5)

        if thread.is_alive():
            logger.warning("Portal thread did not stop within 5 seconds, skipping loop.close()")
        elif not loop.is_closed():
            loop.close()

    def __enter__(self) -> "Portal":
        """Start the portal provider and return its Portal instance."""
        self.start()
        return self.portal

    def __exit__(self, _exc_type: object, _exc_val: object, _exc_tb: object) -> None:
        """Stop the portal provider on context exit."""
        self.stop()

    def call[R](self, func: Callable[..., Coroutine[Any, Any, R]], *args: Any, **kwargs: Any) -> R:
        """Call an async function from a synchronous context with a single loop wakeup."""
        return self.call_with_timeout(func, _DEFAULT_CALL_TIMEOUT_SECONDS, *args, **kwargs)

    def call_with_timeout[R](
        self,
        func: Callable[..., Coroutine[Any, Any, R]],
        timeout: float,
        /,
        *args: Any,
        **kwargs: Any,
    ) -> R:
        """Call an async function from a synchronous context with an explicit timeout."""
        raw_timeout: Any = timeout
        if isinstance(raw_timeout, bool) or not isinstance(raw_timeout, (int, float)):
            msg = "Portal timeout must be a positive finite number"
            raise ValueError(msg)

        resolved_timeout = float(raw_timeout)
        if not math.isfinite(resolved_timeout) or resolved_timeout <= 0.0:
            msg = "Portal timeout must be a positive finite number"
            raise ValueError(msg)

        future = self._submit_coro(func, args, kwargs)

        try:
            return future.result(timeout=resolved_timeout)
        except concurrent.futures.TimeoutError:
            future.cancel()
            msg = f"Portal call timed out after {resolved_timeout} seconds"
            raise RuntimeError(msg) from None

    def _submit_coro[R](
        self,
        func: Callable[..., Coroutine[Any, Any, R]],
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> concurrent.futures.Future[R]:
        with self._state_lock:
            loop = self._loop
            thread = self._loop_thread
            if loop is None or thread is None or not thread.is_alive():
                msg = "Portal provider not running. Call start() first."
                raise RuntimeError(msg)
            coro = self._async_caller(func, args, kwargs)
            try:
                return asyncio.run_coroutine_threadsafe(coro, loop)
            except BaseException:
                coro.close()
                raise

    def _consume_start_error(self) -> BaseException | None:
        with self._state_lock:
            start_error = self._start_error
            if start_error is not None:
                self._start_error = None
                self._loop_thread = None
                self._loop = None
                self._pid = None
            return start_error

    def _run_event_loop(self) -> None:
        try:
            loop = create_event_loop()
            with self._state_lock:
                self._loop = loop
            asyncio.set_event_loop(loop)
            loop.call_soon(self._ready_event.set)
        except Exception as exc:
            logger.debug("Portal event loop initialization failed", exc_info=True)
            with self._state_lock:
                self._start_error = exc
            self._ready_event.set()
            return

        try:
            loop.run_forever()
        except Exception:
            logger.exception("Portal background event loop terminated unexpectedly")
        finally:
            self._ready_event.set()

    @staticmethod
    async def _async_caller[R](
        func: Callable[..., Coroutine[Any, Any, R]],
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> R:
        return await func(*args, **kwargs)


class Portal:
    """Portal for calling async functions using PortalProvider."""

    def __init__(self, provider: PortalProvider) -> None:
        """Initialize Portal with a provider."""
        self._provider = provider

    def call[R](self, func: Callable[..., Coroutine[Any, Any, R]], *args: Any, **kwargs: Any) -> R:
        """Call an async function using the portal provider."""
        return self._provider.call(func, *args, **kwargs)

    def call_with_timeout[R](
        self,
        func: Callable[..., Coroutine[Any, Any, R]],
        timeout: float,
        /,
        *args: Any,
        **kwargs: Any,
    ) -> R:
        """Call an async function using the portal provider with an explicit timeout."""
        return self._provider.call_with_timeout(func, timeout, *args, **kwargs)
