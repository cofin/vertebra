"""Unit tests for KeyValueStore, BaseKeyValueStore L1 cache, MemoryStore, and StoresPlugin."""

from __future__ import annotations

import asyncio
import threading
from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast

import pytest

from vertebra.db.adapters.redis import AsyncRedisDriver, RedisConfig
from vertebra.framework._app import Vertebra
from vertebra.framework.storage import MemoryConfig, StoragePlugin
from vertebra.framework.stores import BaseKeyValueStore, KeyValueStore, MemoryStore, StoresPlugin

if TYPE_CHECKING:
    from tests.unit.conftest import Resp3FakeServer


@pytest.mark.anyio
async def test_key_value_store_redis_invalidation_read_through_and_ttl_renewal(
    resp3_server: Resp3FakeServer,
) -> None:
    """KeyValueStore attaches AsyncRedisDriver invalidation, populates read-through pttl, and renews driver px TTL."""
    driver = AsyncRedisDriver(RedisConfig(url=resp3_server.redis_url))
    store = KeyValueStore(driver=driver)
    try:
        await store.set("session-1", b"tok", expires_in=10)
        assert "vertebra:session-1" in store._entries
        driver.handle_invalidation_push(["vertebra:session-1"])
        assert "vertebra:session-1" not in store._entries

        await driver.set("vertebra:warm", b"cached-payload", px=3000)
        assert "vertebra:warm" not in store._entries
        loaded = await store.get("warm")
        assert loaded == b"cached-payload"
        assert "vertebra:warm" in store._entries
        cached_val, cached_exp = store._entries["vertebra:warm"]
        assert cached_val == b"cached-payload"
        assert cached_exp is not None

        hit_renewed = await store.get("warm", renew_for=timedelta(seconds=20))
        assert hit_renewed == b"cached-payload"
        assert 5000 < await driver.pttl("vertebra:warm") <= 20000

        await driver.set("vertebra:miss-renew", b"fresh-payload", px=1500)
        miss_renewed = await store.get("miss-renew", renew_for=timedelta(seconds=25))
        assert miss_renewed == b"fresh-payload"
        assert 5000 < await driver.pttl("vertebra:miss-renew") <= 25000
    finally:
        await store.close()


@pytest.mark.parametrize("store_cls", [BaseKeyValueStore, MemoryStore])
@pytest.mark.parametrize("bad_limit", [-1, -100])
def test_base_native_kv_store_rejects_negative_max_l1_entries(
    store_cls: type[BaseKeyValueStore],
    bad_limit: int,
) -> None:
    """BaseKeyValueStore and subclasses raise ValueError for negative max_l1_entries."""
    with pytest.raises(ValueError, match="max_l1_entries must be >= 0"):
        store_cls(max_l1_entries=bad_limit)


@pytest.mark.anyio
async def test_base_native_kv_store_l1_lru_eviction_and_zero_disable() -> None:
    """BaseKeyValueStore bounds _l1_cache with LRU eviction, promotes hits, and disables L1 at 0."""
    store = BaseKeyValueStore(max_l1_entries=4)
    for idx in range(4):
        await store.set(f"k{idx}", f"v{idx}".encode())
    assert await store.get("k0") == b"v0"
    for idx in range(4, 6):
        await store.set(f"k{idx}", f"v{idx}".encode())
        assert len(store._l1_cache) <= 4
    assert list(store._l1_cache.keys()) == ["vertebra:k3", "vertebra:k0", "vertebra:k4", "vertebra:k5"]

    for idx in range(6, 9):
        await store.set(f"k{idx}", f"v{idx}".encode())
        assert len(store._l1_cache) == 4
    assert await store.get("k6") == b"v6"
    await store.set("k9", b"v9")
    assert len(store._l1_cache) == 4
    assert "vertebra:k6" in store._l1_cache
    assert list(store._l1_cache.keys()) == ["vertebra:k7", "vertebra:k8", "vertebra:k6", "vertebra:k9"]

    disabled = BaseKeyValueStore(max_l1_entries=0)
    await disabled.set("ephemeral", b"123")
    assert len(disabled._l1_cache) == 0
    assert await disabled.get("ephemeral") is None
    assert len(disabled._l1_cache) == 0


class _RecordingDriver:
    """Key-value driver that keeps writes and counts close calls."""

    def __init__(self) -> None:
        self.data: dict[str, tuple[bytes, int | None]] = {}
        self.closes = 0

    async def set(self, key: str, value: bytes, *, px: int | None = None) -> None:
        self.data[key] = (value, px)

    async def get(self, key: str) -> bytes | None:
        entry = self.data.get(key)
        return entry[0] if entry is not None else None

    async def close(self) -> None:
        self.closes += 1


@pytest.mark.anyio
async def test_stores_plugin_injected_store_writes_through_driver_and_closes_once_on_shutdown() -> None:
    """The DI-resolved store writes to its driver, and application shutdown closes that driver once."""
    driver = _RecordingDriver()
    mem_store = MemoryStore(driver=cast("Any", driver), key_prefix="t")
    app = Vertebra(plugins=[StoresPlugin({"cache": mem_store})])
    assert app.dependency_context is not None
    solve = app.dependency_context.solve_sync
    assert solve(BaseKeyValueStore) is mem_store
    assert solve(MemoryStore) is mem_store
    assert solve("store") is mem_store
    assert app.stores["cache"] is mem_store
    store = solve("cache_store")
    await store.set("k1", b"v1", expires_in=5)
    assert driver.data == {"t:k1": (b"v1", 5000)}
    assert await store.get("k1") == b"v1"
    assert driver.closes == 0
    await app.shutdown()
    assert driver.closes == 1


@pytest.mark.parametrize("storage_first", [True, False], ids=["storage-then-stores", "stores-then-storage"])
def test_storage_and_stores_plugins_keep_separate_keys_for_one_alias(storage_first: bool) -> None:
    """An object store and a key-value store sharing the alias `cache` resolve under different names."""
    mem_store = MemoryStore(driver=cast("Any", _RecordingDriver()))
    storage_plugin = StoragePlugin({"default": MemoryConfig(), "cache": MemoryConfig()})
    stores_plugin = StoresPlugin({"cache": mem_store})
    plugins = [storage_plugin, stores_plugin] if storage_first else [stores_plugin, storage_plugin]
    app = Vertebra(plugins=plugins)
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync("cache_store") is mem_store
    assert app.dependency_context.solve_sync("cache_storage") is storage_plugin.async_registry["cache"]


def test_base_key_value_store_l1_cache_thread_safety() -> None:
    """Concurrent L1 mutations and invalidations on MemoryStore succeed without RuntimeError."""
    store = MemoryStore(max_l1_entries=64)
    errors: list[BaseException] = []
    barrier = threading.Barrier(4)

    def worker(worker_id: int) -> None:
        loop = asyncio.new_event_loop()
        try:
            barrier.wait()
            for step in range(80):
                key = f"k-{worker_id}-{step % 20}"
                loop.run_until_complete(store.set(key, f"v-{step}".encode(), expires_in=10))
                loop.run_until_complete(store.get(key))
                if step % 5 == 0:
                    store._on_driver_invalidate([f"vertebra:{key}"])
                if step % 13 == 0:
                    loop.run_until_complete(store.delete(key))
        except BaseException as exc:
            errors.append(exc)
        finally:
            loop.close()

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    assert len(store._l1_cache) <= 64
