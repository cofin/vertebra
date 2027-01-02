"""Unit tests for persistent CacheApexOfflineSyncStore, SQLSpecApexOfflineSyncStore, and lease locking."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest
from sqlspec.adapters.sqlite import SqliteConfig

from vertebra.cache._async import AsyncCacheStore
from vertebra.extensions.ords.apex.bridge import (
    ApexOfflineMutation,
    ApexOfflineSyncEngine,
    CacheApexOfflineSyncStore,
    MemoryApexOfflineSyncStore,
    SQLSpecApexOfflineSyncStore,
    _LeasedOfflineSyncStoreBase,
)
from vertebra.extensions.ords.apex.session import ApexSessionContext
from vertebra.extensions.sqlspec.store import SQLSpecStore
from vertebra.framework.realtime.live import LiveState


def _make_ctx() -> ApexSessionContext:
    return ApexSessionContext(
        app_id=105,
        page_id=12,
        session_id=99,
        app_user="SYNC_USER",
        page_items={"P12_STATUS": "DRAFT"},
    )


async def test_two_engines_sharing_async_cache_store_enforce_watermarks_etags_and_hlc() -> None:
    """Two distinct ApexOfflineSyncEngine instances share watermarks, ETags, and HLC over AsyncCacheStore."""
    cache = AsyncCacheStore("memory://")
    try:
        engine_a = ApexOfflineSyncEngine(store=cache, scope="app105")
        engine_b = ApexOfflineSyncEngine(store=cache, scope="app105")

        await engine_a.register_etag_async("orders_ig:P12_STATUS", "etag-v1")
        wm = await engine_a.record_server_item_write_async("P12_STALE", hlc_timestamp=5000)

        ctx = _make_ctx()
        res_a = await engine_a.sync_batch(
            ctx,
            [
                ApexOfflineMutation(
                    mutation_id="mut-a",
                    region_id="orders_ig",
                    operation="set_item",
                    hlc_timestamp=wm + 10,
                    item_name="P12_STATUS",
                    value="SUBMITTED",
                    etag="etag-v1",
                )
            ],
        )
        assert res_a.applied_ids == ("mut-a",)
        assert res_a.conflict_ids == ()

        res_b = await engine_b.sync_batch(
            res_a.updated_context,
            [
                ApexOfflineMutation(
                    mutation_id="mut-stale-etag",
                    region_id="orders_ig",
                    operation="set_item",
                    hlc_timestamp=wm + 20,
                    item_name="P12_STATUS",
                    value="REPLAYED",
                    etag="etag-v1",
                ),
                ApexOfflineMutation(
                    mutation_id="mut-stale-wm",
                    region_id="orders_ig",
                    operation="set_item",
                    hlc_timestamp=wm,
                    item_name="P12_STALE",
                    value="OLD",
                ),
            ],
        )
        assert res_b.applied_ids == ()
        assert res_b.conflict_ids == ("mut-stale-wm", "mut-stale-etag")
        assert res_b.server_hlc > res_a.server_hlc
    finally:
        await cache.aclose()


async def test_two_engines_sharing_sqlite_sqlspec_store_persist_across_instances(tmp_path: Path) -> None:
    """Two distinct ApexOfflineSyncEngine instances share watermarks, ETags, and HLC via SQLite SQLSpecStore."""
    db_file = tmp_path / "apex_sync.sqlite3"
    sql_store = SQLSpecStore(SqliteConfig(connection_config={"database": str(db_file)}), table_name="apex_sync_kv")
    await sql_store.create_table()

    engine_a = ApexOfflineSyncEngine(store=sql_store, scope="tenant-a")
    engine_b = ApexOfflineSyncEngine(store=sql_store, scope="tenant-a")

    await engine_a.register_etag_async("orders_ig:P12_STATUS", "etag-sql-1")
    ctx = _make_ctx()
    res_a = await engine_a.sync_batch(
        ctx,
        [
            ApexOfflineMutation(
                mutation_id="mut-sql-1",
                region_id="orders_ig",
                operation="set_item",
                hlc_timestamp=1000,
                item_name="P12_STATUS",
                value="APPROVED",
                etag="etag-sql-1",
            )
        ],
    )
    assert res_a.applied_ids == ("mut-sql-1",)

    res_b = await engine_b.sync_batch(
        res_a.updated_context,
        [
            ApexOfflineMutation(
                mutation_id="mut-sql-stale",
                region_id="orders_ig",
                operation="set_item",
                hlc_timestamp=2000,
                item_name="P12_STATUS",
                value="OVERWRITE",
                etag="etag-sql-1",
            )
        ],
    )
    assert res_b.applied_ids == ()
    assert res_b.conflict_ids == ("mut-sql-stale",)
    assert await engine_b.get_current_hlc() == res_b.server_hlc
    assert res_b.server_hlc > res_a.server_hlc


async def test_cache_sync_store_concurrent_lease_locking_cas_watermark_hlc_and_timeout() -> None:
    """Concurrent CacheApexOfflineSyncStore instances serialize CAS, watermarks, HLC, release locks, and time out."""
    cache = AsyncCacheStore("memory://")
    try:
        store_a = CacheApexOfflineSyncStore(
            cache, key_prefix="test:sync:", lock_ttl_seconds=2.0, lock_timeout_seconds=1.0
        )
        store_b = CacheApexOfflineSyncStore(
            cache, key_prefix="test:sync:", lock_ttl_seconds=2.0, lock_timeout_seconds=1.0
        )
        await store_a.set_etag("s1", "doc:1", "v1")

        barrier = asyncio.Barrier(2)

        async def _race_cas(store: CacheApexOfflineSyncStore, new_etag: str) -> bool:
            await barrier.wait()
            return await store.compare_and_set_etag("s1", "doc:1", "v1", new_etag)

        cas_results = await asyncio.gather(_race_cas(store_a, "v2-a"), _race_cas(store_b, "v2-b"))
        assert sorted(cas_results) == [False, True]
        assert await store_a.get_etag("s1", "doc:1") in ("v2-a", "v2-b")
        assert await cache.get("test:sync:lock:s1:etag:doc:1") is None

        wm_barrier = asyncio.Barrier(2)

        async def _race_wm(store: CacheApexOfflineSyncStore, ts: int) -> int:
            await wm_barrier.wait()
            return await store.set_watermark("s1", "P1_VAL", ts)

        await asyncio.gather(_race_wm(store_a, 9000), _race_wm(store_b, 4000))
        assert await store_a.get_watermark("s1", "P1_VAL") == 9000
        assert await cache.get("test:sync:lock:s1:wm:P1_VAL") is None

        hlc_barrier = asyncio.Barrier(4)

        async def _race_hlc(store: CacheApexOfflineSyncStore) -> int:
            await hlc_barrier.wait()
            return await store.advance_hlc("s1")

        hlc_values = await asyncio.gather(
            _race_hlc(store_a),
            _race_hlc(store_b),
            _race_hlc(store_a),
            _race_hlc(store_b),
        )
        assert len(set(hlc_values)) == 4
        assert await store_a.get_hlc("s1") == max(hlc_values)
        assert await cache.get("test:sync:lock:s1:hlc") is None

        await cache.set("test:sync:lock:s1:etag:doc:locked", b"other-owner", ttl=5.0)
        fast_timeout_store = CacheApexOfflineSyncStore(
            cache,
            key_prefix="test:sync:",
            lock_ttl_seconds=5.0,
            lock_timeout_seconds=0.05,
        )
        with pytest.raises(TimeoutError, match="lease lock"):
            await fast_timeout_store.compare_and_set_etag("s1", "doc:locked", None, "v1")
        assert await cache.get("test:sync:lock:s1:etag:doc:locked") == b"other-owner"
    finally:
        await cache.aclose()


async def test_sqlspec_sync_store_concurrent_lease_locking_cas_watermark_hlc_and_timeout(tmp_path: Path) -> None:
    """Concurrent SQLSpecApexOfflineSyncStore instances serialize CAS, watermarks, HLC, release locks, and time out."""
    db_file = tmp_path / "race_sync.sqlite3"
    sql_store = SQLSpecStore(SqliteConfig(connection_config={"database": str(db_file)}), table_name="race_kv")
    await sql_store.create_table()

    store_a = SQLSpecApexOfflineSyncStore(
        sql_store, key_prefix="sql:sync:", lock_ttl_seconds=2.0, lock_timeout_seconds=2.0
    )
    store_b = SQLSpecApexOfflineSyncStore(
        sql_store, key_prefix="sql:sync:", lock_ttl_seconds=2.0, lock_timeout_seconds=2.0
    )
    await store_a.set_etag("s2", "doc:1", "v1")

    barrier = asyncio.Barrier(2)

    async def _race_cas(store: SQLSpecApexOfflineSyncStore, new_etag: str) -> bool:
        await barrier.wait()
        return await store.compare_and_set_etag("s2", "doc:1", "v1", new_etag)

    cas_results = await asyncio.gather(_race_cas(store_a, "v2-a"), _race_cas(store_b, "v2-b"))
    assert sorted(cas_results) == [False, True]
    assert await sql_store.get("sql:sync:lock:s2:etag:doc:1") is None

    wm_barrier = asyncio.Barrier(2)

    async def _race_wm(store: SQLSpecApexOfflineSyncStore, ts: int) -> int:
        await wm_barrier.wait()
        return await store.set_watermark("s2", "P2_VAL", ts)

    await asyncio.gather(_race_wm(store_a, 7500), _race_wm(store_b, 2500))
    assert await store_a.get_watermark("s2", "P2_VAL") == 7500
    assert await sql_store.get("sql:sync:lock:s2:wm:P2_VAL") is None

    hlc_barrier = asyncio.Barrier(2)

    async def _race_hlc(store: SQLSpecApexOfflineSyncStore) -> int:
        await hlc_barrier.wait()
        return await store.advance_hlc("s2")

    hlc_vals = await asyncio.gather(_race_hlc(store_a), _race_hlc(store_b))
    assert len(set(hlc_vals)) == 2
    assert await store_a.get_hlc("s2") == max(hlc_vals)
    assert await sql_store.get("sql:sync:lock:s2:hlc") is None

    await sql_store.set("sql:sync:lock:s2:hlc", b"held-by-other", expires_in=10.0)
    short_store = SQLSpecApexOfflineSyncStore(
        sql_store, key_prefix="sql:sync:", lock_ttl_seconds=5.0, lock_timeout_seconds=0.05
    )
    with pytest.raises(TimeoutError, match="lease lock"):
        await short_store.advance_hlc("s2")
    assert await sql_store.get("sql:sync:lock:s2:hlc") == b"held-by-other"


def test_sync_store_invalid_arguments_and_l1_rejection_fail_closed() -> None:
    """Reject blank key prefixes, non-positive lock/TTL bounds, and L1-backed AsyncCacheStore."""
    cache = AsyncCacheStore("memory://")
    invalid_kwargs: tuple[dict[str, Any], ...] = (
        {"key_prefix": "   "},
        {"ttl_seconds": 0.0},
        {"ttl_seconds": -5.0},
        {"lock_ttl_seconds": 0.0},
        {"lock_timeout_seconds": -1.0},
    )
    for kwargs in invalid_kwargs:
        with pytest.raises(ValueError):
            CacheApexOfflineSyncStore(cache, **kwargs)

    l1_cache = AsyncCacheStore("memory://", l1_url="memory://")
    with pytest.raises(ValueError, match="L1"):
        CacheApexOfflineSyncStore(l1_cache)

    bad_scope: Any = "   "
    with pytest.raises(ValueError):
        ApexOfflineSyncEngine(scope=bad_scope)


async def test_multi_worker_sync_batch_race_and_custom_store_cas_conflict() -> None:
    """Losing multi-worker sync_batch racers classify conflicts and never double-apply to pool or LiveState."""

    class _StatusLiveState(LiveState):
        p12_status: str = "DRAFT"

    class _CountingConn:
        def __init__(self) -> None:
            self.writes = 0

        async def execute(self, statement: str, _parameters: Any = None) -> None:
            if "APEX_SESSION.ATTACH" not in statement and "SET_SESSION_STATE" in statement:
                self.writes += 1

    class _CountingPool:
        def __init__(self) -> None:
            self.conn = _CountingConn()
            self.acquire_count = 0

        @asynccontextmanager
        async def acquire(self) -> AsyncGenerator[_CountingConn]:
            self.acquire_count += 1
            yield self.conn

    cache = AsyncCacheStore("memory://")
    try:
        pool = _CountingPool()
        live = _StatusLiveState()
        engine_a = ApexOfflineSyncEngine(store=cache, scope="lock")
        engine_b = ApexOfflineSyncEngine(store=cache, scope="lock")
        await engine_a.register_etag_async("orders_ig:P12_STATUS", "etag-v1")

        barrier = asyncio.Barrier(2)

        async def _race(engine: ApexOfflineSyncEngine, mid: str, val: str) -> Any:
            await barrier.wait()
            return await engine.sync_batch(
                _make_ctx(),
                [
                    ApexOfflineMutation(
                        mutation_id=mid,
                        region_id="orders_ig",
                        operation="set_item",
                        hlc_timestamp=5000,
                        item_name="P12_STATUS",
                        value=val,
                        etag="etag-v1",
                    )
                ],
                pool=pool,
                live_state=live,
            )

        res_a, res_b = await asyncio.gather(_race(engine_a, "mut-a", "A"), _race(engine_b, "mut-b", "B"))
        assert sorted((len(res_a.applied_ids), len(res_b.applied_ids))) == [0, 1]
        assert sorted((len(res_a.conflict_ids), len(res_b.conflict_ids))) == [0, 1]
        assert pool.acquire_count == 1
        assert pool.conn.writes == 1
        assert live.p12_status in ("A", "B")
    finally:
        await cache.aclose()

    class _AlwaysLoseCASStore:
        async def get_watermark(self, scope: str, item_name: str) -> int | None:
            del scope, item_name
            return None

        async def set_watermark(self, scope: str, item_name: str, hlc_timestamp: int) -> int:
            del scope, item_name
            return hlc_timestamp

        async def get_etag(self, scope: str, resource_key: str) -> str | None:
            del scope, resource_key
            return "etag-v1"

        async def set_etag(self, scope: str, resource_key: str, etag: str) -> None:
            del scope, resource_key, etag

        async def compare_and_set_etag(
            self,
            scope: str,
            resource_key: str,
            expected_etag: str | None,
            new_etag: str,
        ) -> bool:
            del scope, resource_key, expected_etag, new_etag
            return False

        async def get_hlc(self, scope: str) -> int | None:
            del scope
            return 0

        async def advance_hlc(self, scope: str, observed_hlc: int | None = None) -> int:
            del scope
            return (observed_hlc or 0) + 1

    custom_pool = _CountingPool()
    custom_live = _StatusLiveState()
    custom_engine = ApexOfflineSyncEngine(store=_AlwaysLoseCASStore(), scope="custom")
    custom_res = await custom_engine.sync_batch(
        _make_ctx(),
        [
            ApexOfflineMutation(
                mutation_id="mut-lost",
                region_id="orders_ig",
                operation="set_item",
                hlc_timestamp=100,
                item_name="P12_STATUS",
                value="SHOULD_NOT_APPLY",
                etag="etag-v1",
            )
        ],
        pool=custom_pool,
        live_state=custom_live,
    )
    assert custom_res.applied_ids == ()
    assert custom_res.conflict_ids == ("mut-lost",)
    assert custom_pool.conn.writes == 0
    assert custom_live.p12_status == "DRAFT"
    assert custom_res.updated_context.page_items["P12_STATUS"] == "DRAFT"


async def test_leased_store_preserves_primary_exception_and_skips_delete_after_ttl_expiry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lease release errors never mask primary exceptions and expired leases never delete another worker's lock."""

    class _FakeLeasedStore(_LeasedOfflineSyncStoreBase):
        def __init__(self, *, fail_delete: bool = False) -> None:
            super().__init__(key_prefix="lease:", lock_ttl_seconds=1.0, lock_timeout_seconds=1.0)
            self.kv: dict[str, bytes] = {}
            self.fail_delete = fail_delete
            self.delete_calls = 0

        async def _kv_get(self, key: str) -> bytes | None:
            return self.kv.get(key)

        async def _kv_set(self, key: str, value: bytes, ttl_seconds: float | None) -> None:
            del ttl_seconds
            self.kv[key] = value

        async def _kv_set_if_absent(self, key: str, value: bytes, ttl_seconds: float) -> bool:
            del ttl_seconds
            if key in self.kv:
                return False
            self.kv[key] = value
            return True

        async def _kv_delete(self, key: str) -> None:
            self.delete_calls += 1
            if self.fail_delete:
                raise RuntimeError("release backend failure")
            self.kv.pop(key, None)

    failing_store = _FakeLeasedStore(fail_delete=True)
    with pytest.raises(ValueError, match="primary body error"):
        async with failing_store._acquire_lease("s", "k"):
            raise ValueError("primary body error")
    assert failing_store.delete_calls == 1

    now = [100.0]
    monkeypatch.setattr("vertebra.extensions.ords.apex.bridge.time.monotonic", lambda: now[0])
    expiry_store = _FakeLeasedStore()
    async with expiry_store._acquire_lease("s", "k"):
        now[0] = 102.0
    assert expiry_store.delete_calls == 0

    mem = MemoryApexOfflineSyncStore()
    mem.set_etag_sync("s", "k", "e1")
    assert await mem.get_etag("s", "k") == "e1"
    assert mem.set_watermark_sync("s", "P1", 10) == 10
    assert mem.advance_hlc_sync("s", 10) > 10
