"""SSE body helpers shared by the agent wire tests."""

import asyncio
from collections.abc import AsyncIterable, AsyncIterator

from vertebra._vertebra import TopicSubscription

__all__ = ("FakeSharedStore", "python_stream")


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

    async def relay_listener(self, pattern: str) -> AsyncIterator[tuple[str, bytes]]:
        queue: asyncio.Queue[tuple[str, bytes]] = asyncio.Queue()
        self.listeners.append(queue)
        while True:
            yield await queue.get()
