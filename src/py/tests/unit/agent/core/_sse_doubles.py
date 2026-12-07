"""Shared SSE stream and threading helpers for agent core SSE unit tests."""

import asyncio
import threading
from collections.abc import AsyncIterator, Callable


async def _take[T](stream: AsyncIterator[T], count: int) -> list[T]:
    """Read ``count`` items from a broker stream, failing instead of hanging."""
    async with asyncio.timeout(5):
        return [await anext(stream) for _ in range(count)]


def _run_threads(target: Callable[[int], None], count: int) -> None:
    """Start ``count`` threads that call ``target(index)`` together and wait for all of them."""
    barrier = threading.Barrier(count)

    def run(index: int) -> None:
        barrier.wait(5)
        target(index)

    threads = [threading.Thread(target=run, args=(index,)) for index in range(count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)


async def _drain(stream: AsyncIterator[bytes]) -> list[bytes]:
    """Read a broker byte stream until it ends, failing instead of hanging."""
    async with asyncio.timeout(5):
        return [chunk async for chunk in stream]
