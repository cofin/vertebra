"""Unit tests for the Django Vertebra CacheBackend."""

import datetime as dt
import time
from typing import TYPE_CHECKING, Any, cast

import pytest
from django.core.cache.backends.base import DEFAULT_TIMEOUT

from vertebra.extensions.django import CacheBackend
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from pathlib import Path


@pytest.mark.parametrize("scheme", ["shm", "memory", "file"])
async def test_django_cache_backend_sync_and_async_matrix(scheme: str, tmp_path: "Path") -> None:
    """CacheBackend executes full sync and async operations across multiple backends with L1 SHM."""
    if scheme == "file":
        location = f"file://{tmp_path / 'cache'}"
    elif scheme == "shm":
        location = f"shm://dj_test_{time.time_ns()}"
    else:
        location = "memory://"
    params = {"TIMEOUT": 60, "OPTIONS": {"L1_LOCATION": f"shm://dj_l1_{time.time_ns()}"}}
    cache = CacheBackend(location, params)
    try:
        cache.set("k_sync", "v_sync")
        assert cache.get("k_sync") == "v_sync"
        assert cache.has_key("k_sync") is True
        assert cache.add("k_sync", "v_dup") is False
        assert cache.add("k_sync2", "v_add") is True
        assert cache.get_many(["k_sync", "k_sync2"]) == {"k_sync": "v_sync", "k_sync2": "v_add"}
        cache.set_many({"k_m1": "v1", "k_m2": "v2"})
        assert cache.get("k_m1") == "v1"
        assert cache.touch("k_sync", timeout=120) is True
        cache.delete_many(["k_m1", "k_m2"])
        assert cache.get("k_m1") is None
        assert cache.delete("k_sync2") is True
        assert cache.delete("k_missing") is False

        await cache.aset("k_async", "v_async")
        assert await cache.aget("k_async") == "v_async"
        assert await cache.ahas_key("k_async") is True
        assert await cache.aadd("k_async", "v_dup") is False
        assert await cache.aadd("k_async2", "v_add") is True
        assert await cache.aget_many(["k_async", "k_async2"]) == {"k_async": "v_async", "k_async2": "v_add"}
        await cache.aset_many({"k_am1": "av1", "k_am2": "av2"})
        assert await cache.aget("k_am1") == "av1"
        assert await cache.atouch("k_async", timeout=120) is True
        await cache.adelete_many(["k_am1", "k_am2"])
        assert await cache.aget("k_am1") is None
        assert await cache.adelete("k_async2") is True

        with pytest.raises(ValueError, match="Key 'num_sync' not found"):
            cache.incr("num_sync", delta=10)
        with pytest.raises(ValueError, match="Key 'num_sync' not found"):
            cache.decr("num_sync", delta=3)
        with pytest.raises(ValueError, match="Key 'num_async' not found"):
            await cache.aincr("num_async", delta=20)
        with pytest.raises(ValueError, match="Key 'num_async' not found"):
            await cache.adecr("num_async", delta=5)

        cache.set("num_sync", 0)
        await cache.aset("num_async", 0)
        assert cache.incr("num_sync", delta=10) == 10
        assert cache.decr("num_sync", delta=3) == 7
        assert await cache.aincr("num_async", delta=20) == 20
        assert await cache.adecr("num_async", delta=5) == 15

        cache.clear()
        assert cache.get("k_sync") is None
        await cache.aclear()
        assert await cache.aget("k_async") is None
    finally:
        cache.close()
        await cache.aclose()


async def test_django_cache_relative_ttl_and_zero_timeout_semantics() -> None:
    """CacheBackend passes relative TTL durations rather than epoch timestamps and honors <=0/None timeouts."""
    cache = CacheBackend("memory://", {"TIMEOUT": 60, "KEY_PREFIX": "ttltest"})
    recorded_ttls: list[float | None] = []
    orig_sync_store = cache._sync_store

    class _ProxySyncStore:
        def __init__(self, inner: Any) -> None:
            self._inner = inner

        def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
            recorded_ttls.append(ttl)
            self._inner.set(key, value, ttl=ttl)

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

    cast("Any", cache)._sync_store = _ProxySyncStore(orig_sync_store)
    try:
        cache.set("default_ttl", "v1", timeout=DEFAULT_TIMEOUT)
        cache.set("explicit_ttl", "v2", timeout=30)
        cache.set("delta_ttl", "v3", timeout=dt.timedelta(seconds=45))
        cache.set("forever_ttl", "v4", timeout=None)

        assert recorded_ttls == [60.0, 30.0, 45.0, None]
        assert cache.get("forever_ttl") == "v4"

        cache.set("default_ttl", "expired", timeout=0)
        assert cache.get("default_ttl") is None

        cache.set("explicit_ttl", "expired", timeout=-5)
        assert cache.get("explicit_ttl") is None

        assert cache.add("forever_ttl", "dup", timeout=0) is False
        assert cache.get("forever_ttl") == "v4"
        assert cache.add("never_stored", "skip", timeout=0) is True
        assert cache.get("never_stored") is None

        assert cache.touch("forever_ttl", timeout=0) is True
        assert cache.get("forever_ttl") is None
        assert cache.touch("forever_ttl", timeout=0) is False

        cache.set_many({"m1": 1, "m2": 2}, timeout=30)
        assert cache.get("m1") == 1
        cache.set_many({"m1": 10, "m2": 20}, timeout=0)
        assert cache.get("m1") is None
        assert cache.get("m2") is None

        await cache.aset("async_forever", "av", timeout=None)
        assert await cache.aget("async_forever") == "av"
        assert await cache.aadd("async_forever", "dup", timeout=0) is False
        assert await cache.aadd("async_skip", "skip", timeout=-1) is True
        assert await cache.aget("async_skip") is None
        assert await cache.atouch("async_forever", timeout=0) is True
        assert await cache.aget("async_forever") is None
        assert await cache.atouch("async_forever", timeout=0) is False
    finally:
        cache.close()
        await cache.aclose()


@pytest.mark.parametrize(
    ("timeout", "expected_present"),
    [
        (0.5, True),
        (30, True),
        (dt.timedelta(seconds=45), True),
        (None, True),
        (0, False),
        (-1, False),
    ],
    ids=["float", "int", "timedelta", "none", "zero", "negative"],
)
async def test_django_cache_backend_ttl_variants_and_shared_memory_consistency(
    timeout: float | int | dt.timedelta | None,
    expected_present: bool,
) -> None:
    """Verify CacheBackend accepts float, int, timedelta, and None TTLs and shares memory:// state."""
    cache = CacheBackend("memory://", {"TIMEOUT": 0.5, "KEY_PREFIX": "ttl_variant"})
    try:
        assert cache.default_timeout == 0.5
        cache.set("sync_key", {"ok": True}, timeout=timeout)
        assert (await cache.aget("sync_key") is not None) is expected_present
        await cache.aset("async_key", {"ok": "async"}, timeout=timeout)
        assert (cache.get("async_key") is not None) is expected_present
    finally:
        cache.close()
        await cache.aclose()


async def test_django_cache_batching_serializers_list_location_and_atomic_add() -> None:
    """CacheBackend supports batched *_many, list LOCATION, configurable SERIALIZER, and single-RTT add()."""
    cache_list = CacheBackend(["memory://", "memory://secondary"], {"KEY_PREFIX": "batch"})
    batch_calls: list[str] = []
    orig_sync = cache_list._sync_store
    has_calls = 0

    class _SpySyncStore:
        def get_many(self, keys: Any) -> dict[str, bytes]:
            batch_calls.append("get_many")
            return orig_sync.get_many(keys)

        def set_many(self, entries: Any, *, ttl: float | None = None) -> None:
            batch_calls.append("set_many")
            orig_sync.set_many(entries, ttl=ttl)

        def delete_many(self, keys: Any) -> int:
            batch_calls.append("delete_many")
            return orig_sync.delete_many(keys)

        def has(self, key: str) -> bool:
            nonlocal has_calls
            has_calls += 1
            return orig_sync.has(key)

        def __getattr__(self, name: str) -> Any:
            return getattr(orig_sync, name)

    cast("Any", cache_list)._sync_store = _SpySyncStore()
    cache_list.set_many({"a": 1, "b": "two"})
    assert cache_list.get_many(["a", "b"]) == {"a": 1, "b": "two"}
    cache_list.delete_many(["a", "b"])
    assert batch_calls == ["set_many", "get_many", "delete_many"]

    assert cache_list.add("once", "val", timeout=60) is True
    assert cache_list.add("once", "dup", timeout=60) is False
    assert has_calls == 0
    cache_list.close()

    json_cache = CacheBackend("memory://", {"OPTIONS": {"SERIALIZER": "json"}})
    json_cache.set("doc", {"k": [1, 2]})
    assert json_cache.get("doc") == {"k": [1, 2]}
    json_cache.close()

    pickle_cache = CacheBackend("memory://", {"OPTIONS": {"SERIALIZER": "pickle"}})
    payload = {"tags": {"alpha", "beta"}, "pair": (1, 2)}
    pickle_cache.set("obj", payload)
    assert pickle_cache.get("obj") == payload
    pickle_cache.close()

    with pytest.raises(ImproperConfigurationError, match="Unsupported cache serializer"):
        CacheBackend("memory://", {"OPTIONS": {"SERIALIZER": "yaml"}})


async def test_django_cache_incr_rejects_expired_and_raced_keys_without_phantom_counter() -> None:
    """CacheBackend.incr and aincr reject expired or concurrently deleted keys without synthesizing a counter."""
    cache = CacheBackend("memory://", {"TIMEOUT": 60, "KEY_PREFIX": "incr_race"})
    try:
        cache.set("ephemeral", 10, timeout=0.01)
        time.sleep(0.03)
        with pytest.raises(ValueError, match="Key 'ephemeral' not found"):
            cache.incr("ephemeral", delta=5)
        assert cache.get("ephemeral") is None

        await cache.aset("async_ephemeral", 10, timeout=0.01)
        time.sleep(0.03)
        with pytest.raises(ValueError, match="Key 'async_ephemeral' not found"):
            await cache.aincr("async_ephemeral", delta=5)
        assert await cache.aget("async_ephemeral") is None

        class _RacySyncStore:
            key_prefix = "incr_race"

            def __init__(self) -> None:
                self.data: dict[str, bytes] = {}

            def get(self, key: str) -> bytes | None:
                val = self.data.get(key)
                self.data.pop(key, None)
                return val

            def incr(self, key: str, delta: int = 1) -> int:
                cur = int(self.data[key].decode("ascii")) if key in self.data else 0
                new_val = cur + delta
                self.data[key] = str(new_val).encode("ascii")
                return new_val

            def delete(self, key: str) -> bool:
                return self.data.pop(key, None) is not None

            def close(self) -> None:
                return None

        racy = _RacySyncStore()
        cast("Any", cache)._sync_store = racy
        full_key = cache._store_key("raced")
        racy.data[full_key] = b"7"
        with pytest.raises(ValueError, match="Key 'raced' not found"):
            cache.incr("raced", delta=3)
        assert full_key not in racy.data
    finally:
        cache.close()
        await cache.aclose()
