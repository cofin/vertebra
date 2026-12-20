"""Unit tests for LockedCacheStoreAdapter and shared cache TTL helpers."""

import threading
import time
from datetime import timedelta
from types import SimpleNamespace
from typing import Any, cast

import pytest

from vertebra.cache import SyncCacheStore
from vertebra.extensions.web import cache_store as cache_store_mod
from vertebra.extensions.web.cache_store import (
    LockedCacheStoreAdapter,
    resolve_cache_ttl,
    ttl_to_milliseconds,
)


class _FakeSyncDriver:
    """Thread-safe in-memory remote sync driver stub for LockedCacheStoreAdapter tests."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._data: dict[str, bytes] = {}
        self.get_calls: list[str] = []
        self.pexpire_calls: list[tuple[str, int]] = []
        self.closed = False

    def get(self, key: str) -> bytes | None:
        with self._lock:
            self.get_calls.append(key)
            return self._data.get(key)

    def set(self, key: str, value: bytes, *, px: int | None = None) -> None:
        _ = px
        with self._lock:
            self._data[key] = value

    def pexpire(self, key: str, ttl_ms: int) -> None:
        with self._lock:
            self.pexpire_calls.append((key, ttl_ms))

    def delete(self, key: str) -> None:
        with self._lock:
            self._data.pop(key, None)

    def close(self) -> None:
        self.closed = True


class _FakeAsyncDriver:
    """Async remote driver stub supporting invalidation listener registration."""

    def __init__(self) -> None:
        self._data: dict[str, bytes] = {}
        self.get_calls: list[str] = []
        self.listeners: list[Any] = []
        self.closed = False

    def add_invalidation_listener(self, listener: Any) -> None:
        self.listeners.append(listener)

    async def get(self, key: str) -> bytes | None:
        self.get_calls.append(key)
        return self._data.get(key)

    async def set(self, key: str, value: bytes, *, px: int | None = None) -> None:
        _ = px
        self._data[key] = value

    async def delete(self, key: str) -> None:
        self._data.pop(key, None)

    async def scan(self, cursor: int, *, match: str = "*", count: int = 500) -> tuple[int, list[str]]:
        _ = (cursor, match, count)
        return 0, list(self._data.keys())

    async def unlink(self, *keys: str) -> None:
        for key in keys:
            self._data.pop(key, None)

    async def close(self) -> None:
        self.closed = True


def test_locked_cache_store_adapter_concurrent_stress() -> None:
    """Verify LockedCacheStoreAdapter handles 8-thread concurrent get/set/delete/evict without races."""
    remote = _FakeSyncDriver()
    store = LockedCacheStoreAdapter(sync_driver=remote, key_prefix="stress", max_entries=32)
    barrier = threading.Barrier(8, timeout=5.0)
    errors: list[BaseException] = []

    def _worker(worker_id: int) -> None:
        try:
            barrier.wait(timeout=5.0)
            for idx in range(150):
                key = f"k{(worker_id * 17 + idx) % 64}"
                payload = f"v-{worker_id}-{idx}".encode()
                store.set_sync(key, payload, expires_in=30)
                _ = store.get_sync(key)
                if idx % 5 == 0:
                    store.delete_sync(key)
                if idx % 11 == 0:
                    store._on_driver_invalidate([f"stress:{key}".encode()])
        except (RuntimeError, KeyError, ValueError, TypeError, LookupError, AssertionError) as exc:
            errors.append(exc)

    threads = [threading.Thread(target=_worker, args=(wid,)) for wid in range(8)]
    try:
        for thread in threads:
            thread.start()
    finally:
        for thread in threads:
            if thread.ident is not None:
                thread.join(timeout=5.0)

    assert all(not thread.is_alive() for thread in threads)
    assert errors == []
    assert len(store._entries) <= 32


async def test_locked_cache_store_adapter_async_and_ttl_helpers() -> None:
    """Verify LockedCacheStoreAdapter async ops, invalidation listener, and TTL helpers."""
    async_driver = _FakeAsyncDriver()
    store = LockedCacheStoreAdapter(async_driver=async_driver, key_prefix="demo", max_entries=16)
    assert len(async_driver.listeners) == 1

    await store.set("alpha", "one", expires_in=timedelta(seconds=10))
    assert await store.get("alpha") == b"one"
    await store.set_many({"beta": b"two", "gamma": b"three"})
    assert await store.get_many(["alpha", "beta", "missing"]) == {
        "alpha": b"one",
        "beta": b"two",
        "missing": None,
    }

    async_driver.listeners[0]([b"demo:alpha"])
    await async_driver.delete("demo:alpha")
    assert await store.get("alpha") is None

    await store.delete_all()
    assert await store.get("beta") is None
    await store.close()
    assert async_driver.closed is True

    assert ttl_to_milliseconds(None) is None
    assert ttl_to_milliseconds(1.5) == 1500
    assert ttl_to_milliseconds(timedelta(seconds=2)) == 2000
    with pytest.raises(ValueError, match="positive duration"):
        ttl_to_milliseconds(0)
    assert resolve_cache_ttl(0, zero_means_forever=True) == (True, None)
    assert resolve_cache_ttl(0, zero_means_forever=False) == (False, 0.0)
    assert resolve_cache_ttl(-5, zero_means_forever=True) == (False, None)
    assert resolve_cache_ttl(None, default_timeout=60) == (True, 60.0)


async def test_locked_cache_store_renew_for_reads_sync_cache_when_absent_from_entries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify renew_for fetches and touches _sync_cache even when _entries lacks the key."""
    now = [time.monotonic()]
    monkeypatch.setattr(cache_store_mod, "time", SimpleNamespace(monotonic=lambda: now[0]))
    monkeypatch.setattr(
        cache_store_mod,
        "SyncCacheStore",
        lambda *args, **kwargs: SyncCacheStore(*args, _clock=lambda: now[0], **kwargs),
    )
    store = LockedCacheStoreAdapter(key_prefix="renew", max_entries=16)
    try:
        assert store._sync_cache is not None
        store._sync_cache.set("k", b"payload", ttl=5.0)
        assert not store._entries

        now[0] += 4.0
        assert store.get_sync("k", renew_for=10) == b"payload"
        assert not store._entries

        now[0] += 4.0
        assert store.get_sync("k") == b"payload"

        assert await store.get("k", renew_for=10) == b"payload"
        assert not store._entries
        now[0] += 8.0
        assert await store.get("k") == b"payload"
        assert not store._entries
    finally:
        await store.close()


async def test_locked_cache_store_expired_local_l1_queries_remote_driver(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify an expired local L1 entry falls through to the remote sync or async driver."""
    now = [time.monotonic()]
    monkeypatch.setattr(cache_store_mod, "time", SimpleNamespace(monotonic=lambda: now[0]))

    sync_driver = _FakeSyncDriver()
    sync_store = LockedCacheStoreAdapter(sync_driver=sync_driver, key_prefix="rem", max_entries=16)
    async_driver = _FakeAsyncDriver()
    async_store = LockedCacheStoreAdapter(async_driver=async_driver, key_prefix="rem", max_entries=16)
    try:
        sync_store.set_sync("item", b"stale", expires_in=2)
        sync_driver.set("rem:item", b"fresh-sync")
        now[0] += 5.0
        assert sync_store.get_sync("item") == b"fresh-sync"
        assert sync_driver.get_calls == ["rem:item"]

        await async_store.set("item", b"stale", expires_in=2)
        await async_driver.set("rem:item", b"fresh-async")
        now[0] += 5.0
        assert await async_store.get("item") == b"fresh-async"
        assert async_driver.get_calls == ["rem:item"]
    finally:
        await sync_store.close()
        await async_store.close()


async def test_locked_cache_store_concurrent_set_vs_expired_get_renew_for(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify an expired get(..., renew_for=...) cannot evict a concurrent fresh set()."""
    now = [time.monotonic()]
    monkeypatch.setattr(cache_store_mod, "time", SimpleNamespace(monotonic=lambda: now[0]))
    monkeypatch.setattr(
        cache_store_mod,
        "SyncCacheStore",
        lambda *args, **kwargs: SyncCacheStore(*args, _clock=lambda: now[0], **kwargs),
    )
    store = LockedCacheStoreAdapter(key_prefix="race", max_entries=16)
    try:
        for idx in range(40):
            key = f"k{idx}"
            store.set_sync(key, b"old", expires_in=1)
            now[0] += 2.0
            barrier = threading.Barrier(2, timeout=5.0)
            observed: list[bytes | None] = []

            def _reader(
                target: str = key, gate: threading.Barrier = barrier, out: list[bytes | None] = observed
            ) -> None:
                gate.wait(timeout=5.0)
                out.append(store.get_sync(target, renew_for=30))

            def _writer(target: str = key, gate: threading.Barrier = barrier) -> None:
                gate.wait(timeout=5.0)
                store.set_sync(target, b"fresh", expires_in=30)

            reader = threading.Thread(target=_reader)
            writer = threading.Thread(target=_writer)
            try:
                reader.start()
                writer.start()
            finally:
                if reader.ident is not None:
                    reader.join(timeout=5.0)
                if writer.ident is not None:
                    writer.join(timeout=5.0)

            assert not reader.is_alive()
            assert not writer.is_alive()
            assert observed[0] in (None, b"fresh")
            assert store.get_sync(key) == b"fresh"
            assert not store._entries
    finally:
        await store.close()


async def test_locked_cache_store_delegates_to_sync_cache_without_holding_lock() -> None:
    """Verify SyncCacheStore operations run with _lock unlocked and leave _entries empty."""
    store = LockedCacheStoreAdapter(key_prefix="nolock", max_entries=16)
    assert store._sync_cache is not None
    inner: SyncCacheStore = store._sync_cache
    locked_states: list[tuple[str, bool]] = []

    class _SpySyncCache:
        def get(self, key: str) -> bytes | None:
            locked_states.append(("get", store._lock.locked()))
            return inner.get(key)

        def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
            locked_states.append(("set", store._lock.locked()))
            inner.set(key, value, ttl=ttl)

        def touch(self, key: str, *, ttl: float | None = None) -> bool:
            locked_states.append(("touch", store._lock.locked()))
            return inner.touch(key, ttl=ttl)

        def delete(self, key: str) -> bool:
            locked_states.append(("delete", store._lock.locked()))
            return inner.delete(key)

        def clear(self) -> None:
            locked_states.append(("clear", store._lock.locked()))
            inner.clear()

        def close(self) -> None:
            inner.close()

    store._sync_cache = cast("SyncCacheStore", _SpySyncCache())
    try:
        store.set_sync("a", b"1", expires_in=10)
        assert store.get_sync("a") == b"1"
        assert store.get_sync("a", renew_for=20) == b"1"
        store.delete_sync("a")
        await store.set("b", b"2", expires_in=10)
        assert await store.get("b") == b"2"
        assert await store.get("b", renew_for=20) == b"2"
        await store.delete("b")
        await store.delete_all()
        assert not store._entries
        assert {op for op, _ in locked_states} == {"get", "set", "touch", "delete", "clear"}
        assert all(not was_locked for _, was_locked in locked_states)
    finally:
        await store.close()
