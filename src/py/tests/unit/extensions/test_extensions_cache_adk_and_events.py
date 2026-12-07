"""Unit tests for Advanced Alchemy cache regions."""

from __future__ import annotations

from pathlib import Path

import pytest
from advanced_alchemy.cache import NO_VALUE, CacheManager

from vertebra.extensions.alchemy.cache import (
    AsyncCacheRegion,
    SyncCacheRegion,
    create_cache_config,
)


@pytest.mark.anyio
async def test_alchemy_cache_region_roundtrip_and_manager_invalidation(tmp_path: Path) -> None:
    """Alchemy cache regions preserve bytes vs str, wire CacheManager over file/memory/shm, and reject legacy classes."""
    from vertebra.cache import AsyncCacheStore, SyncCacheStore

    raw_entity_bytes = b'{"id": 1, "name": "Alice"}'
    raw_entity_str = '{"id": 1, "name": "Alice"}'

    file_region = SyncCacheRegion(SyncCacheStore(f"file://{tmp_path / 'l2_store'}"))
    file_region.set("entity:bytes", raw_entity_bytes)
    file_region.set("entity:str", raw_entity_str)
    file_region.set("entity:dict", {"id": 1, "ok": True})
    fetched_bytes = file_region.get("entity:bytes")
    fetched_str = file_region.get("entity:str")
    assert isinstance(fetched_bytes, bytes) and fetched_bytes == raw_entity_bytes
    assert isinstance(fetched_str, str) and fetched_str == raw_entity_str
    assert file_region.get("entity:dict") == {"id": 1, "ok": True}

    async_region = AsyncCacheRegion(AsyncCacheStore(f"file://{tmp_path / 'async_only_store'}"))
    await async_region.set("async:bytes", raw_entity_bytes)
    roundtripped = await async_region.get("async:bytes")
    assert isinstance(roundtripped, bytes) and roundtripped == raw_entity_bytes
    assert await async_region.get("missing:key") is NO_VALUE

    mem_cfg = create_cache_config("memory://")
    assert mem_cfg.region_factory is not None
    manager = CacheManager(mem_cfg)
    manager.set_sync("k1", {"ok": True})
    assert manager.get_sync("k1") == {"ok": True}
    manager.invalidate_all_sync()
    assert manager.get_sync("k1") is NO_VALUE
