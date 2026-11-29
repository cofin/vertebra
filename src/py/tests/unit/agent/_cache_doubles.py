"""Memory cache-store doubles shared by the MCP session and task wire tests."""

from typing import Any

import anyio.lowlevel

from vertebra.cache import AsyncCacheStore

__all__ = ("CountingCacheStore", "YieldingCacheStore")


class YieldingCacheStore(AsyncCacheStore):
    """Memory cache store that yields to the event loop before each call, as a remote backend does."""

    async def get(self, key: str) -> bytes | None:
        await anyio.lowlevel.checkpoint()
        return await super().get(key)

    async def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
        await anyio.lowlevel.checkpoint()
        await super().set(key, value, ttl=ttl)

    async def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        await anyio.lowlevel.checkpoint()
        return await super().add(key, value, ttl=ttl)

    async def delete(self, key: str) -> bool:
        await anyio.lowlevel.checkpoint()
        return await super().delete(key)

    async def touch(self, key: str, *, ttl: float | None = None) -> bool:
        await anyio.lowlevel.checkpoint()
        return await super().touch(key, ttl=ttl)

    async def incr(self, key: str, delta: int = 1) -> int:
        await anyio.lowlevel.checkpoint()
        return await super().incr(key, delta)


class CountingCacheStore(AsyncCacheStore):
    """Memory cache store that records the name of each ``get``/``set``/``add``/``touch``/``incr`` call."""

    def __init__(self, url: str = "memory://", **kwargs: Any) -> None:
        super().__init__(url, **kwargs)
        self.calls: list[str] = []

    async def get(self, key: str) -> bytes | None:
        self.calls.append("get")
        return await super().get(key)

    async def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
        self.calls.append("set")
        await super().set(key, value, ttl=ttl)

    async def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        self.calls.append("add")
        return await super().add(key, value, ttl=ttl)

    async def touch(self, key: str, *, ttl: float | None = None) -> bool:
        self.calls.append("touch")
        return await super().touch(key, ttl=ttl)

    async def incr(self, key: str, delta: int = 1) -> int:
        self.calls.append("incr")
        return await super().incr(key, delta)
