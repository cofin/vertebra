"""SSE body helpers shared by the agent wire tests."""

import asyncio
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator
from types import ModuleType
from typing import Any, Self, cast

import pytest

from vertebra._vertebra import TopicSubscription, init_transport, sse_drain_detached
from vertebra._vertebra._testing import sse_capture, sse_captured

__all__ = ("FakeSharedStore", "HubCapture", "generator_stream", "python_stream", "reset_shared_relay")


def python_stream(body: bytes | AsyncIterable[bytes] | TopicSubscription | None) -> AsyncIterator[bytes]:
    """Return the async iterator of a Python SSE body.

    Args:
        body: A route or controller response body.

    Returns:
        The body's async byte iterator; an iterator body is returned as itself.

    Raises:
        AssertionError: If the body is missing, buffered bytes, or a hub ``TopicSubscription``.
    """
    assert body is not None and not isinstance(body, bytes | TopicSubscription)
    return aiter(body)


def generator_stream(body: object) -> AsyncGenerator[bytes]:
    """Return a Python SSE body that the caller can iterate and ``aclose``.

    Args:
        body: A route or controller response body.

    Returns:
        The body itself, typed as an async generator.

    Raises:
        AssertionError: If the body is buffered bytes, a hub ``TopicSubscription``, or lacks ``__aiter__``/``aclose``.
    """
    assert not isinstance(body, bytes | TopicSubscription)
    assert hasattr(body, "__aiter__") and hasattr(body, "aclose")
    return cast("AsyncGenerator[bytes]", body)


def reset_shared_relay() -> list[asyncio.Task[None]]:
    """Cancel every shared-mode relay task and forget them so the next test starts its own listener.

    Tasks whose loop is already closed are dropped without a cancel, which would raise on a closed loop.

    Returns:
        The cancelled tasks that belong to the running loop, for an async caller to await before closing
        the stores they listen on; empty when no loop is running.
    """
    from vertebra.framework.realtime import streams as sse_hub

    try:
        running: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
    except RuntimeError:
        running = None
    owned: list[asyncio.Task[None]] = []
    for task in sse_hub._RELAY.tasks.values():
        loop = task.get_loop()
        if loop.is_closed():
            continue
        task.cancel()
        if loop is running:
            owned.append(task)
    sse_hub._RELAY.tasks.clear()
    return owned


class HubCapture:
    """Embedded transport whose stream sink records hub control frames.

    Args:
        monkeypatch: Fixture used to force ``ready_module.hub_transport_ready`` to report a ready hub.
        ready_module: Module whose ``hub_transport_ready`` is patched; ``None`` leaves readiness untouched.
    """

    def __init__(self, monkeypatch: pytest.MonkeyPatch | None = None, ready_module: ModuleType | None = None) -> None:
        self._monkeypatch = monkeypatch
        self._ready_module = ready_module

    def __enter__(self) -> Self:
        init_transport()
        sse_capture()
        sse_drain_detached()
        if self._ready_module is not None:
            assert self._monkeypatch is not None
            self._monkeypatch.setattr(self._ready_module, "hub_transport_ready", lambda: True)
        return self

    def __exit__(self, *_: object) -> None:
        sse_capture(False)

    def frames(self) -> list[dict[str, Any]]:
        """Return and clear the control frames captured since the previous call."""
        return sse_captured()


class FakeSharedStore:
    """In-memory stand-in for a Redis store: capped logs plus a relay fanned out to every listener."""

    scheme = "redis"

    def __init__(self, *, fail: bool = False) -> None:
        self.logs: dict[str, tuple[int, list[bytes]]] = {}
        self.listeners: list[asyncio.Queue[tuple[str, bytes]]] = []
        self.fail = fail

    async def append_capped(
        self, key: str, value: bytes, *, maxlen: int, ttl: float | None = None, channel: str | None = None
    ) -> int:
        if self.fail:
            raise ConnectionError("store down")
        seq, entries = self.logs.get(key, (0, []))
        seq += 1
        entries = [*entries, value][-maxlen:]
        self.logs[key] = (seq, entries)
        if channel:
            for queue in self.listeners:
                queue.put_nowait((channel, b"%d\n" % seq + value))
        return seq

    async def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        seq, entries = self.logs.get(key, (0, []))
        return seq, list(entries)

    async def delete_capped(self, key: str) -> bool:
        return self.logs.pop(key, None) is not None

    async def relay_listener(self, pattern: str) -> AsyncGenerator[tuple[str, bytes]]:
        queue: asyncio.Queue[tuple[str, bytes]] = asyncio.Queue()
        self.listeners.append(queue)
        while True:
            yield await queue.get()
