"""Public-seam unit tests for the framework-neutral ``vertebra.cache`` package."""

import asyncio
import inspect
import struct
import sys
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest

import vertebra.cache._sync as cache_sync
from tests._support.resp_server import Resp3FakeServer
from tests._support.resp_server import resp3_server as resp3_server
from vertebra._vertebra import LeaseBroker, SharedCache
from vertebra.cache import AsyncCacheStore, SyncCacheStore
from vertebra.cache.backends import (
    _INCR_WITH_TTL_SCRIPT,
    _AsyncRespBackend,
    _decode_envelope_deadline,
    _SyncRespBackend,
)
from vertebra.cache.keys import _ENVELOPE_MAGIC, _INCR_EXISTING_SCRIPT, _decode_envelope, _encode_envelope
from vertebra.storage import AsyncObjectStore, SyncObjectStore
from vertebra.typing import MissingDependencyError, PreconditionError, reset_dependency_cache
from vertebra.utils.serializers import encode_msgpack_bytes

if TYPE_CHECKING:
    from collections.abc import Callable, Generator
    from pathlib import Path


@contextmanager
def _shm_segment(prefix: str = "vtb-test-cache") -> "Generator[str]":
    segment = f"{prefix}-{uuid.uuid4().hex[:10]}"
    try:
        yield segment
    finally:
        handle = SharedCache(segment, capacity_bytes=65536, max_entries=16)
        handle.close()
        handle.unlink()


def _build_backend_url(kind: str, tmp_path: "Path", stack: ExitStack) -> tuple[str, str | None]:
    if kind == "memory":
        return "memory://", None
    if kind == "shm":
        seg = stack.enter_context(_shm_segment("vtb-test-shm"))
        return f"shm://{seg}", None
    if kind == "file":
        root = tmp_path / f"store-{uuid.uuid4().hex[:8]}"
        root.mkdir(parents=True, exist_ok=True)
        return f"file://{root}", None
    if kind == "memory+shm":
        seg = stack.enter_context(_shm_segment("vtb-test-l1"))
        return "memory://", f"shm://{seg}"
    msg = f"Unknown test backend kind: {kind!r}"
    raise AssertionError(msg)


def test_sync_and_async_constructors_match_signature() -> None:
    """SyncCacheStore and AsyncCacheStore expose identical ``__init__`` parameter contracts."""
    sync_params = list(inspect.signature(SyncCacheStore.__init__).parameters.values())[1:]
    async_params = list(inspect.signature(AsyncCacheStore.__init__).parameters.values())[1:]
    assert [(p.name, p.kind, p.default) for p in sync_params] == [(p.name, p.kind, p.default) for p in async_params]


@pytest.mark.parametrize(
    ("url", "l1_url", "capacity", "key_prefix"),
    [
        ("unknown://localhost", None, 16, "vtb:cache:"),
        ("noscheme", None, 16, "vtb:cache:"),
        ("http://localhost", None, 16, "vtb:cache:"),
        ("memory://", "bad://l1", 16, "vtb:cache:"),
        ("memory://", None, 0, "vtb:cache:"),
        ("memory://", None, -5, "vtb:cache:"),
        ("memory://", None, 16, ""),
        ("memory://", None, 16, "   "),
        ("memory://", None, 16, "vtb:*"),
        ("memory://", None, 16, "vtb:?"),
        ("memory://", None, 16, "vtb:[a]"),
    ],
)
def test_invalid_configuration_raises_value_error(
    url: str,
    l1_url: str | None,
    capacity: int,
    key_prefix: str,
) -> None:
    """Unknown schemes, bad ``l1_url``, non-positive capacity, and invalid ``key_prefix`` raise ``ValueError``."""
    with pytest.raises(ValueError):
        SyncCacheStore(url, l1_url=l1_url, capacity=capacity, key_prefix=key_prefix)
    with pytest.raises(ValueError):
        AsyncCacheStore(url, l1_url=l1_url, capacity=capacity, key_prefix=key_prefix)


@pytest.mark.parametrize(
    ("url", "masked_module", "expected_extra"),
    [
        ("valkey://localhost:6379/0", "vertebra.db.adapters.valkey._native", "valkey"),
        ("valkeys://localhost:6379/0", "vertebra.db.adapters.valkey._native", "valkey"),
        ("redis://localhost:6379/0", "vertebra.db.adapters.redis._native", "redis"),
        ("rediss://localhost:6379/0", "vertebra.db.adapters.redis._native", "redis"),
        ("s3://bucket/prefix", "vertebra.storage._native", "storage"),
        ("gs://bucket/prefix", "vertebra.storage._native", "storage"),
        ("az://container/prefix", "vertebra.storage._native", "storage"),
        ("r2://bucket/prefix", "vertebra.storage._native", "storage"),
        ("oci://bucket/prefix", "vertebra.storage._native", "storage"),
        ("file:///tmp/vtb-missing-dep-test", "vertebra.storage._native", "storage"),
        ("sqlite:///:memory:", "vertebra.db.adapters.sqlite._native", "sqlite"),
        ("sqlite3:///:memory:", "vertebra.db.adapters.sqlite._native", "sqlite"),
        ("postgres://localhost:5432/cache", "vertebra.db.adapters.postgres._native", "postgres"),
        ("postgresql://localhost:5432/cache", "vertebra.db.adapters.postgres._native", "postgres"),
        ("mysql://localhost:3306/cache", "vertebra.db.adapters.mysql._native", "mysql"),
        ("mariadb://localhost:3306/cache", "vertebra.db.adapters.mysql._native", "mysql"),
        ("mssql://localhost:1433/cache", "vertebra.db.adapters.mssql._native", "mssql"),
        ("oracle://localhost:1521/FREEPDB1", "vertebra.db.adapters.oracle._native", "oracle"),
        ("duckdb:///:memory:", "vertebra.db.adapters.duckdb._native", "duckdb"),
    ],
)
def test_missing_native_driver_raises_missing_dependency_error(
    monkeypatch: pytest.MonkeyPatch,
    url: str,
    masked_module: str,
    expected_extra: str,
) -> None:
    """Missing optional driver wheels raise ``MissingDependencyError`` for matching URL schemes."""
    monkeypatch.setitem(sys.modules, masked_module, None)
    reset_dependency_cache()
    try:
        with pytest.raises(MissingDependencyError) as sync_exc:
            SyncCacheStore(url)
        assert sync_exc.value.install_package == f"vertebra-core[{expected_extra}]"
        assert f"vertebra-core[{expected_extra}]" in sync_exc.value.hint

        with pytest.raises(MissingDependencyError) as async_exc:
            AsyncCacheStore(url)
        assert async_exc.value.install_package == f"vertebra-core[{expected_extra}]"
        assert f"vertebra-core[{expected_extra}]" in async_exc.value.hint
    finally:
        monkeypatch.undo()
        reset_dependency_cache()


@pytest.mark.parametrize(
    ("backend_kind", "expected"),
    [("memory", "memory"), ("shm", "shm"), ("file", "file"), ("memory+shm", "memory")],
)
async def test_cache_store_exposes_scheme(backend_kind: str, expected: str, tmp_path: "Path") -> None:
    """Sync and async stores report the URL scheme of their backing tier, not of the L1 tier."""
    with ExitStack() as stack:
        url, l1_url = _build_backend_url(backend_kind, tmp_path, stack)
        sync_store = SyncCacheStore(url, l1_url=l1_url, capacity=16)
        async_store = AsyncCacheStore(url, l1_url=l1_url, capacity=16)
        try:
            assert (sync_store.scheme, async_store.scheme) == (expected, expected)
        finally:
            sync_store.close()
            await async_store.aclose()


@pytest.mark.parametrize("scheme", ["redis", "valkey"])
def test_get_many_pipelines_gets_on_resp_store(scheme: str, resp3_server: "Resp3FakeServer") -> None:
    """A Valkey or Redis store answers ``get_many`` with one pipelined ``GET`` per distinct key."""
    url = resp3_server.redis_url if scheme == "redis" else resp3_server.valkey_url
    store = SyncCacheStore(url, key_prefix="vtb:many:")
    try:
        store.set("alpha", b"one")
        store.set("beta", b"two")
        sent = len(resp3_server.commands)

        assert store.get_many(["alpha", "missing", "beta", "alpha"]) == {"alpha": b"one", "beta": b"two"}
        assert store.get_many([]) == {}

        gets = [command for command in resp3_server.commands[sent:] if command[0].upper() == b"GET"]
        assert [command[1] for command in gets] == [b"vtb:many:alpha", b"vtb:many:missing", b"vtb:many:beta"]
    finally:
        store.close()


@pytest.mark.parametrize("backend_kind", ["memory", "shm", "file", "memory+shm"])
def test_sync_crud_across_backends(backend_kind: str, tmp_path: "Path") -> None:
    """SyncCacheStore supports full CRUD, conditional add, batch ops, and stats across backends."""
    with ExitStack() as stack:
        url, l1_url = _build_backend_url(backend_kind, tmp_path, stack)
        store = SyncCacheStore(url, l1_url=l1_url, capacity=64)
        try:
            assert store.get("missing") is None
            assert store.has("missing") is False
            assert store.delete("missing") is False

            store.set("alpha", b"one")
            assert store.has("alpha") is True
            assert store.get("alpha") == b"one"

            assert store.add("alpha", b"two") is False
            assert store.get("alpha") == b"one"
            assert store.add("beta", b"two") is True
            assert store.get("beta") == b"two"

            store.set_many({"gamma": b"three", "delta": b"four"})
            assert store.get_many(["alpha", "gamma", "missing"]) == {"alpha": b"one", "gamma": b"three"}

            assert store.delete("alpha") is True
            assert store.get("alpha") is None
            assert store.delete_many(["beta", "gamma", "beta", "missing"]) == 2
            assert store.has("beta") is False
            assert store.has("delta") is True

            snapshot = store.stats()
            assert snapshot.capacity == 64
            assert snapshot.hits >= 3
            assert snapshot.misses >= 1
        finally:
            store.close()


@pytest.mark.parametrize("backend_kind", ["memory", "shm", "file", "memory+shm"])
async def test_async_crud_across_backends(backend_kind: str, tmp_path: "Path") -> None:
    """AsyncCacheStore supports full async CRUD, conditional add, batch ops, and stats across backends."""
    with ExitStack() as stack:
        url, l1_url = _build_backend_url(backend_kind, tmp_path, stack)
        store = AsyncCacheStore(url, l1_url=l1_url, capacity=64)
        try:
            assert await store.get("missing") is None
            assert await store.has("missing") is False
            assert await store.delete("missing") is False

            await store.set("alpha", b"one")
            assert await store.has("alpha") is True
            assert await store.get("alpha") == b"one"

            assert await store.add("alpha", b"two") is False
            assert await store.add("beta", b"two") is True

            await store.set_many({"gamma": b"three", "delta": b"four"})
            assert await store.get_many(["alpha", "gamma", "missing"]) == {"alpha": b"one", "gamma": b"three"}

            assert await store.delete("alpha") is True
            assert await store.delete_many(["beta", "gamma", "missing"]) == 2
            assert await store.has("delta") is True

            snapshot = await store.stats()
            assert snapshot.capacity == 64
            assert snapshot.hits >= 2
            assert snapshot.misses >= 1
        finally:
            await store.aclose()


@pytest.mark.parametrize("l1_mode", [False, True])
async def test_async_from_sync_shares_memory_state_and_survives_aclose(l1_mode: bool) -> None:
    """``AsyncCacheStore.from_sync`` shares memory state with sync store and ``aclose()`` keeps data intact."""
    with ExitStack() as stack:
        l1_url = f"shm://{stack.enter_context(_shm_segment('vtb-from-sync'))}" if l1_mode else None
        sync_store = SyncCacheStore("memory://", l1_url=l1_url, capacity=32)
        async_store = AsyncCacheStore.from_sync(sync_store)
        try:
            sync_store.set("shared", b"sync-value")
            assert await async_store.get("shared") == b"sync-value"

            await async_store.set("from-async", b"async-value")
            assert sync_store.get("from-async") == b"async-value"

            await async_store.aclose()
            assert sync_store.get("shared") == b"sync-value"
            assert sync_store.get("from-async") == b"async-value"
            assert sync_store.stats().hits >= 3
        finally:
            sync_store.close()


async def test_async_from_sync_shares_shm_segment() -> None:
    """``AsyncCacheStore.from_sync`` attaches to the same POSIX SHM segment without clobbering on ``aclose()``."""
    with _shm_segment("vtb-shm-from-sync") as seg:
        sync_store = SyncCacheStore(f"shm://{seg}", capacity=32)
        async_store = AsyncCacheStore.from_sync(sync_store)
        try:
            sync_store.set("item", b"payload")
            assert await async_store.get("item") == b"payload"
            await async_store.aclose()
            assert sync_store.get("item") == b"payload"
        finally:
            sync_store.close()


@pytest.mark.parametrize("backend_kind", ["memory", "shm", "file"])
def test_incr_initializes_default_ttl_and_rejects_non_integer_bytes(
    backend_kind: str,
    tmp_path: "Path",
) -> None:
    """``incr`` initializes missing keys to ``delta`` and raises ``ValueError`` on non-integer bytes."""
    with ExitStack() as stack:
        url, l1_url = _build_backend_url(backend_kind, tmp_path, stack)
        now = 100.0
        clock = None if backend_kind == "shm" else (lambda: now)
        store = SyncCacheStore(url, l1_url=l1_url, default_ttl=5.0, _clock=clock)
        try:
            assert store.incr("counter", 3) == 3
            assert store.incr("counter", 4) == 7
            assert store.get("counter") == b"7"

            if clock is not None:
                now = 106.0
                assert store.get("counter") is None
                assert store.incr("counter", 2) == 2

            store.set("bad-text", b"not-an-int")
            with pytest.raises(ValueError):
                store.incr("bad-text")

            store.set("bad-underscore", b"1_0")
            with pytest.raises(ValueError):
                store.incr("bad-underscore")
        finally:
            store.close()


@pytest.mark.parametrize("backend_kind", ["memory", "shm", "file"])
async def test_async_incr_and_non_integer_rejection(backend_kind: str, tmp_path: "Path") -> None:
    """Async ``incr`` initializes missing keys with ``default_ttl`` and rejects non-integer bytes."""
    with ExitStack() as stack:
        url, l1_url = _build_backend_url(backend_kind, tmp_path, stack)
        now = 200.0
        clock = None if backend_kind == "shm" else (lambda: now)
        store = AsyncCacheStore(url, l1_url=l1_url, default_ttl=5.0, _clock=clock)
        try:
            assert await store.incr("counter", 5) == 5
            assert await store.incr("counter", -2) == 3

            if clock is not None:
                now = 206.0
                assert await store.incr("counter", 9) == 9

            await store.set("bad", b"xyz")
            with pytest.raises(ValueError):
                await store.incr("bad")
        finally:
            await store.aclose()


@pytest.mark.parametrize("backend_kind", ["memory", "file"])
async def test_ttl_expiration_and_touch_with_injected_clock(backend_kind: str, tmp_path: "Path") -> None:
    """TTL expiration, non-positive TTL immediate expiry, and ``touch`` honor an injected clock."""
    now = 1000.0

    def clock() -> float:
        return now

    with ExitStack() as stack:
        url, _ = _build_backend_url(backend_kind, tmp_path, stack)
        sync_store = SyncCacheStore(url, default_ttl=10.0, _clock=clock)
        async_store = AsyncCacheStore(url, default_ttl=10.0, _clock=clock, key_prefix="vtb:async:")
        try:
            sync_store.set("a", b"val-a")
            sync_store.set("zero", b"z", ttl=0.0)
            sync_store.set("neg", b"n", ttl=-1.0)
            assert sync_store.get("zero") is None
            assert sync_store.get("neg") is None

            now += 6.0
            assert sync_store.get("a") == b"val-a"
            assert sync_store.touch("a", ttl=10.0) is True
            assert sync_store.touch("missing", ttl=5.0) is False

            now += 6.0
            assert sync_store.get("a") == b"val-a"

            now += 10.0
            assert sync_store.get("a") is None
            assert sync_store.touch("a", ttl=5.0) is False

            await async_store.set("b", b"val-b", ttl=4.0)
            now += 3.0
            assert await async_store.touch("b", ttl=8.0) is True
            now += 6.0
            assert await async_store.get("b") == b"val-b"
            assert await async_store.touch("b", ttl=0.0) is True
            assert await async_store.get("b") is None
        finally:
            sync_store.close()
            await async_store.aclose()


def test_memory_lru_eviction_updates_stats_and_bounds_size() -> None:
    """LRU capacity eviction updates ``stats().evictions`` and bounds ``stats().size``."""
    now = 50.0
    store = SyncCacheStore("memory://", capacity=2, _clock=lambda: now)
    try:
        store.set("k1", b"v1")
        store.set("k2", b"v2")
        assert store.get("k1") == b"v1"
        store.set("k3", b"v3")

        assert store.get("k2") is None
        assert store.get("k1") == b"v1"
        assert store.get("k3") == b"v3"

        snapshot = store.stats()
        assert snapshot.evictions == 1
        assert snapshot.size == 2
        assert snapshot.capacity == 2

        store.set("k4", b"v4", ttl=1.0)
        now += 2.0
        store.set("k5", b"v5")
        after_expiry = store.stats()
        assert after_expiry.expirations == 1
        assert after_expiry.size == 2
    finally:
        store.close()


@pytest.mark.parametrize(
    ("backend_kind", "prefix_a", "prefix_b"),
    [
        ("shm", "svc-a:", "svc-b:"),
        ("shm", "long-namespace-" + ("x" * 70) + ":", "long-namespace-" + ("y" * 70) + ":"),
        ("file", "svc-a:", "svc-b:"),
    ],
)
def test_prefix_isolation_on_clear_and_delete_prefix(
    backend_kind: str,
    prefix_a: str,
    prefix_b: str,
    tmp_path: "Path",
) -> None:
    """Distinct ``key_prefix`` stores sharing one backend never clear each other."""
    with ExitStack() as stack:
        url, _ = _build_backend_url(backend_kind, tmp_path, stack)
        store_a = SyncCacheStore(url, key_prefix=prefix_a)
        store_b = SyncCacheStore(url, key_prefix=prefix_b)
        try:
            store_a.set("users:1", b"a1")
            store_a.set("users:2", b"a2")
            store_a.set("other:1", b"a3")
            store_b.set("users:1", b"b1")
            store_b.set("other:1", b"b2")

            removed = store_a.delete_prefix("users:")
            assert removed == 2
            assert store_a.get("users:1") is None
            assert store_a.get("other:1") == b"a3"
            assert store_b.get("users:1") == b"b1"

            store_a.clear()
            assert store_a.get("other:1") is None
            assert store_b.get("users:1") == b"b1"
            assert store_b.get("other:1") == b"b2"
        finally:
            store_a.close()
            store_b.close()


def test_shm_long_keys_above_128_bytes_roundtrip_and_stay_isolated() -> None:
    """Keys exceeding 128 UTF-8 bytes hash via BLAKE2b without collisions and stay namespace-scoped."""
    with _shm_segment("vtb-shm-longkey") as seg:
        store_a = SyncCacheStore(f"shm://{seg}", key_prefix="ns-a:")
        store_b = SyncCacheStore(f"shm://{seg}", key_prefix="ns-b:")
        try:
            shared_stem = "segment-" + ("é" * 60) + "-"
            key_one = shared_stem + "alpha"
            key_two = shared_stem + "beta"
            assert len(key_one.encode("utf-8")) > 128

            store_a.set(key_one, b"v1")
            store_a.set(key_two, b"v2")
            store_b.set(key_one, b"b1")

            assert store_a.get(key_one) == b"v1"
            assert store_a.get(key_two) == b"v2"
            assert store_b.get(key_one) == b"b1"

            assert store_a.delete_prefix("segment-") == 2
            assert store_a.get(key_one) is None
            assert store_b.get(key_one) == b"b1"
        finally:
            store_a.close()
            store_b.close()


async def test_oversize_shm_payloads_evict_stale_l1_and_pure_shm() -> None:
    """Payloads above configured SHM limits evict stale entries in pure SHM and L1+L2 stores."""
    with (
        _shm_segment("vtb-shm-pure") as pure_seg,
        _shm_segment("vtb-shm-l1") as l1_seg,
        _shm_segment("vtb-shm-def") as default_seg,
    ):
        pure_shm = SyncCacheStore(f"shm://{pure_seg}?max_value_bytes=856")
        tiered_sync = SyncCacheStore("memory://", l1_url=f"shm://{l1_seg}?max_value_bytes=856")
        tiered_async = AsyncCacheStore.from_sync(tiered_sync)
        default_shm = SyncCacheStore(f"shm://{default_seg}")
        raw_l1 = SharedCache(l1_seg, capacity_bytes=65536, max_entries=2048)
        try:
            pure_shm.set("k", b"small")
            assert pure_shm.get("k") == b"small"
            pure_shm.set("k", b"x" * 900)
            assert pure_shm.get("k") is None

            tiered_sync.set("big", b"initial-small")
            assert tiered_sync.get("big") == b"initial-small"

            oversize = b"z" * 1024
            tiered_sync.set("big", oversize)
            assert raw_l1.get("vtb:cache:big") is None
            assert tiered_sync.get("big") == oversize
            assert await tiered_async.get("big") == oversize
            assert raw_l1.get("vtb:cache:big") is None

            max_default = b"d" * 65_536
            default_shm.set("k64", max_default)
            assert default_shm.get("k64") == max_default
            default_shm.set("k64", b"d" * 65_537)
            assert default_shm.get("k64") is None
        finally:
            raw_l1.close()
            default_shm.close()
            await tiered_async.aclose()
            tiered_sync.close()
            pure_shm.close()


@pytest.mark.parametrize("payload_size", [856, 857, 1024, 16_384, 65_536])
async def test_shm_store_large_payload_roundtrip_overwrite_and_delete(payload_size: int) -> None:
    """Default ``shm://`` stores round-trip payloads up to 64 KiB across sync and async handles."""
    with _shm_segment("vtb-shm-large") as seg:
        sync_store = SyncCacheStore(f"shm://{seg}", capacity=64)
        async_store = AsyncCacheStore.from_sync(sync_store)
        try:
            payload = bytes((i % 251) for i in range(payload_size))
            sync_store.set("blob", payload)
            assert sync_store.get("blob") == payload
            assert await async_store.get("blob") == payload
            assert await async_store.has("blob") is True

            assert sync_store.add("blob", b"duplicate") is False
            assert await async_store.add("blob2", payload) is True
            assert sync_store.get("blob2") == payload

            sync_store.set("blob", b"tiny")
            assert await async_store.get("blob") == b"tiny"
            await async_store.set("blob", payload)
            assert sync_store.get("blob") == payload

            assert sync_store.touch("blob", ttl=60.0) is True
            assert await async_store.get("blob") == payload
            assert sync_store.delete("blob") is True
            assert await async_store.get("blob") is None
            assert await async_store.delete("blob2") is True
        finally:
            await async_store.aclose()
            sync_store.close()


async def test_shm_url_query_params_kwarg_overrides_and_cross_attach() -> None:
    """``shm://`` query parameters configure limits cleanly and cross-handle attaches adopt creator limits."""
    with (
        _shm_segment("vtb-shm-qp") as qp_seg,
        _shm_segment("vtb-shm-ovr") as ovr_seg,
        _shm_segment("vtb-shm-inl") as inline_seg,
    ):
        qp_store = SyncCacheStore(f"shm://{qp_seg}?max_value_bytes=131072&arena_bytes=262144&capacity=64")
        ovr_store = AsyncCacheStore(
            f"shm://{ovr_seg}?max_value_bytes=856",
            max_value_bytes=16_384,
            arena_bytes=65_536,
        )
        inline_creator = SyncCacheStore(f"shm://{inline_seg}", max_value_bytes=856)
        inline_attacher = AsyncCacheStore(f"shm://{inline_seg}")
        try:
            assert qp_store._shm_name == qp_seg
            assert qp_store._shm is not None
            assert qp_store._shm.max_value_bytes == 131_072
            assert qp_store._shm.arena_bytes == 262_144
            raw_stats = qp_store._shm.stats()
            assert raw_stats.max_value_bytes == 131_072
            assert raw_stats.arena_bytes == 262_144
            assert qp_store.stats().capacity == 64

            payload_100k = b"Q" * 100_000
            qp_store.set("big", payload_100k)
            assert qp_store.get("big") == payload_100k

            assert ovr_store._shm is not None
            assert ovr_store._shm.max_value_bytes == 16_384
            assert ovr_store._shm.arena_bytes == 65_536
            payload_12k = b"O" * 12_000
            await ovr_store.set("k", payload_12k)
            assert await ovr_store.get("k") == payload_12k

            assert inline_creator._shm is not None
            assert inline_creator._shm.max_value_bytes == 856
            assert inline_creator._shm.arena_bytes == 0
            assert inline_attacher._shm is not None
            assert inline_attacher._shm.max_value_bytes == 856
            assert inline_attacher._shm_max_value_bytes == 856
            inline_creator.set("small", b"ok")
            assert await inline_attacher.get("small") == b"ok"
            await inline_attacher.set("small", b"x" * 1024)
            assert inline_creator.get("small") is None
        finally:
            await inline_attacher.aclose()
            inline_creator.close()
            await ovr_store.aclose()
            qp_store.close()


class _ShmTargetHandle:
    """Uniform async-callable adapter over ``SharedCache``, ``SyncCacheStore``, and ``AsyncCacheStore``."""

    def __init__(self, target: str, segment: str) -> None:
        self._target = target
        self._raw: SharedCache | None = None
        self._sync: SyncCacheStore | None = None
        self._async: AsyncCacheStore | None = None
        if target == "shared_cache":
            self._raw = SharedCache(
                segment,
                capacity_bytes=65_536,
                max_entries=32,
                max_value_bytes=8192,
                arena_bytes=16_384,
            )
        elif target == "sync":
            self._sync = SyncCacheStore(f"shm://{segment}?max_value_bytes=8192&arena_bytes=16384&capacity=32")
        elif target == "async":
            self._async = AsyncCacheStore(f"shm://{segment}?max_value_bytes=8192&arena_bytes=16384&capacity=32")
        else:
            msg = f"Unknown SHM test target: {target!r}"
            raise AssertionError(msg)

    async def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
        if self._raw is not None:
            assert self._raw.set(key, value, ttl=ttl) is True
        elif self._sync is not None:
            self._sync.set(key, value, ttl=ttl)
        else:
            assert self._async is not None
            await self._async.set(key, value, ttl=ttl)

    async def get(self, key: str) -> bytes | None:
        if self._raw is not None:
            return self._raw.get(key)
        if self._sync is not None:
            return self._sync.get(key)
        assert self._async is not None
        return await self._async.get(key)

    async def has(self, key: str) -> bool:
        if self._raw is not None:
            return bool(self._raw.has_key(key))
        if self._sync is not None:
            return self._sync.has(key)
        assert self._async is not None
        return await self._async.has(key)

    async def stats(self) -> Any:
        if self._raw is not None:
            return self._raw.stats()
        if self._sync is not None:
            return self._sync.stats()
        assert self._async is not None
        return await self._async.stats()

    async def aclose(self) -> None:
        if self._raw is not None:
            self._raw.close()
        elif self._sync is not None:
            self._sync.close()
        elif self._async is not None:
            await self._async.aclose()


@pytest.mark.parametrize("target", ["shared_cache", "sync", "async"])
@pytest.mark.parametrize("keep_ttl", [None, 60.0])
async def test_shm_arena_reclaims_expired_entries_before_evicting_live_entries(
    target: str,
    keep_ttl: float | None,
) -> None:
    """Arena wraparound reclaims expired large payloads before evicting live entries and keeps evictions at zero."""
    with _shm_segment("vtb-shm-ttl-reclaim") as seg:
        handle = _ShmTargetHandle(target, seg)
        try:
            keep_payload = b"K" * 4096
            await handle.set("keep", keep_payload, ttl=keep_ttl)
            await handle.set("exp-1", b"1" * 4096, ttl=0.05)
            await handle.set("exp-2", b"2" * 4096, ttl=0.05)
            await handle.set("exp-3", b"3" * 4096, ttl=0.05)

            await asyncio.sleep(0.15)

            new_payload_1 = b"N" * 6000
            new_payload_2 = b"M" * 6000
            await handle.set("new-1", new_payload_1, ttl=60.0)
            await handle.set("new-2", new_payload_2, ttl=60.0)

            assert await handle.get("keep") == keep_payload
            assert await handle.get("exp-1") is None
            assert await handle.get("exp-2") is None
            assert await handle.get("exp-3") is None
            assert await handle.get("new-1") == new_payload_1
            assert await handle.get("new-2") == new_payload_2

            snapshot = await handle.stats()
            assert snapshot.evictions == 0
            assert snapshot.expirations >= 3
        finally:
            await handle.aclose()


@pytest.mark.parametrize("target", ["shared_cache", "sync", "async"])
async def test_shm_arena_evicts_soonest_ttl_live_entry_first(target: str) -> None:
    """Full arena evicts unreferenced live entries in soonest-expiry order and increments ``stats().evictions``."""
    with _shm_segment("vtb-shm-ttl-order") as seg:
        handle = _ShmTargetHandle(target, seg)
        try:
            immortal_payload = b"I" * 4096
            long_payload = b"L" * 4096
            soonest_payload = b"S" * 4096
            medium_payload = b"M" * 4096
            overflow_1 = b"O" * 4096
            overflow_2 = b"P" * 4096

            await handle.set("immortal", immortal_payload, ttl=None)
            await handle.set("long", long_payload, ttl=60.0)
            await handle.set("soonest", soonest_payload, ttl=5.0)
            await handle.set("medium", medium_payload, ttl=20.0)

            await handle.set("overflow-1", overflow_1, ttl=60.0)

            assert await handle.get("soonest") is None
            assert await handle.get("immortal") == immortal_payload
            assert await handle.get("long") == long_payload
            assert await handle.get("medium") == medium_payload
            assert await handle.get("overflow-1") == overflow_1
            assert (await handle.stats()).evictions == 1

            await handle.set("overflow-2", overflow_2, ttl=60.0)

            assert await handle.get("medium") is None
            assert await handle.get("immortal") == immortal_payload
            assert await handle.get("long") == long_payload
            assert await handle.get("overflow-1") == overflow_1
            assert await handle.get("overflow-2") == overflow_2
            assert (await handle.stats()).evictions == 2
        finally:
            await handle.aclose()


@pytest.mark.parametrize("target", ["shared_cache", "sync", "async"])
@pytest.mark.parametrize("touch_method", ["get", "has"])
async def test_shm_arena_clock_protects_recently_read_entry_over_shorter_ttl(
    target: str,
    touch_method: str,
) -> None:
    """Recently read entries survive arena eviction ahead of unreferenced longer-TTL entries."""
    with _shm_segment("vtb-shm-clock") as seg:
        handle = _ShmTargetHandle(target, seg)
        try:
            immortal_payload = b"I" * 4096
            short_payload = b"S" * 4096
            medium_payload = b"M" * 4096
            long_payload = b"L" * 4096
            overflow_1 = b"O" * 4096
            overflow_2 = b"P" * 4096

            await handle.set("immortal", immortal_payload, ttl=None)
            await handle.set("short", short_payload, ttl=5.0)
            await handle.set("medium", medium_payload, ttl=15.0)
            await handle.set("long", long_payload, ttl=60.0)

            await handle.set("overflow-1", overflow_1, ttl=60.0)
            assert await handle.get("short") is None
            assert (await handle.stats()).evictions == 1

            if touch_method == "get":
                assert await handle.get("medium") == medium_payload
            else:
                assert await handle.has("medium") is True

            await handle.set("overflow-2", overflow_2, ttl=60.0)

            assert await handle.get("long") is None
            assert await handle.get("medium") == medium_payload
            assert await handle.get("immortal") == immortal_payload
            assert await handle.get("overflow-1") == overflow_1
            assert await handle.get("overflow-2") == overflow_2
            assert (await handle.stats()).evictions == 2
        finally:
            await handle.aclose()


@pytest.mark.parametrize(
    ("max_value_bytes", "expect_warning"),
    [
        pytest.param(16_384, True, id="explicit-limit-above-existing-segment"),
        pytest.param(512, False, id="explicit-limit-below-existing-segment"),
        pytest.param(None, False, id="default-limit"),
    ],
)
def test_shm_attach_warns_when_existing_segment_limit_is_below_the_requested_one(
    max_value_bytes: int | None,
    expect_warning: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Attaching with an explicit larger ``max_value_bytes`` logs that the creator's limit applies."""
    with _shm_segment("vtb-shm-warn") as segment:
        creator = SyncCacheStore(f"shm://{segment}", max_value_bytes=856)
        try:
            with caplog.at_level("WARNING", logger="vertebra.cache._sync"):
                attacher = (
                    SyncCacheStore(f"shm://{segment}")
                    if max_value_bytes is None
                    else SyncCacheStore(f"shm://{segment}", max_value_bytes=max_value_bytes)
                )
            try:
                warned = [
                    record for record in caplog.records if "already exists with max_value_bytes=856" in record.message
                ]
                assert bool(warned) is expect_warning
                attacher.set("large", b"x" * 1024)
                assert attacher.get("large") is None
            finally:
                attacher.close()
        finally:
            creator.close()


@pytest.mark.parametrize(
    ("url", "kwargs"),
    [
        ("shm://bad-seg?unknown=1", {}),
        ("shm://bad-seg?max_value_bytes=856&max_value_bytes=1024", {}),
        ("shm://bad-seg?max_value_bytes=abc", {}),
        ("shm://bad-seg?max_value_bytes", {}),
        ("shm://bad-seg?max_value_bytes=0", {}),
        ("shm://bad-seg?max_value_bytes=5000000", {}),
        ("shm://bad-seg?capacity=0", {}),
        ("shm://bad-seg?capacity=1048577", {}),
        ("shm://bad-seg", {"capacity": 1_048_577}),
        ("shm://bad-seg#fragment", {}),
        ("shm://bad-seg?max_value_bytes=4096&arena_bytes=4096", {}),
        ("memory://", {"max_value_bytes": 0}),
        ("memory://", {"max_value_bytes": 4 * 1024 * 1024 + 1}),
        ("memory://", {"arena_bytes": -1}),
        ("memory://", {"max_value_bytes": 4096, "arena_bytes": 4096}),
        ("memory://", {"l1_url": "shm://bad-l1?bogus=1"}),
    ],
)
def test_shm_invalid_query_params_and_size_bounds_raise_value_error(
    url: str,
    kwargs: dict[str, Any],
) -> None:
    """Invalid ``shm://`` query parameters and size bounds fail fast with ``ValueError``."""
    with pytest.raises(ValueError):
        SyncCacheStore(url, **kwargs)
    with pytest.raises(ValueError):
        AsyncCacheStore(url, **kwargs)


class _RecordingDriver:
    """Driver stand-in that records capped-log script calls and answers like Redis."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[str, ...], tuple[object, ...]]] = []

    def eval_script(self, script: str, keys: tuple[str, ...], args: tuple[object, ...]) -> object:
        self.calls.append((script, tuple(keys), tuple(args)))
        return [b"3", [b"a", b"b"]] if "LRANGE" in script else 7

    def execute_command(self, *parts: object) -> int:
        self.calls.append(("command", tuple(str(part) for part in parts), ()))
        return 1


class _AsyncRecordingDriver:
    """Async driver stand-in delegating capped-log calls to ``_RecordingDriver``."""

    def __init__(self) -> None:
        self._sync = _RecordingDriver()
        self.calls = self._sync.calls

    async def eval_script(self, script: str, keys: tuple[str, ...], args: tuple[object, ...]) -> object:
        return self._sync.eval_script(script, keys, args)

    async def execute_command(self, *parts: object) -> int:
        return self._sync.execute_command(*parts)


def _capped_stores(
    backend_kind: str, tmp_path: "Path", stack: ExitStack, clock: "Callable[[], float] | None" = None
) -> tuple[SyncCacheStore, AsyncCacheStore]:
    url, _ = _build_backend_url(backend_kind, tmp_path, stack)
    sync_store = SyncCacheStore(url, key_prefix="vtb:capped:", _clock=clock)
    async_store = (
        AsyncCacheStore.from_sync(sync_store)
        if backend_kind == "memory"
        else AsyncCacheStore(url, key_prefix="vtb:capped:", _clock=clock)
    )
    return sync_store, async_store


@pytest.mark.parametrize("backend_kind", ["memory", "file"])
async def test_append_capped_returns_increasing_sequence_and_trims(backend_kind: str, tmp_path: "Path") -> None:
    """``append_capped`` numbers entries from 1 and keeps the newest ``maxlen``, on both store flavors."""
    with ExitStack() as stack:
        sync_store, async_store = _capped_stores(backend_kind, tmp_path, stack)
        assert [sync_store.append_capped("log", b"e%d" % n, maxlen=3) for n in range(1, 4)] == [1, 2, 3]
        assert await async_store.append_capped("log", b"e4", maxlen=3) == 4
        assert await async_store.append_capped("log", b"line\n\x00", maxlen=3) == 5
        expected = (5, [b"e3", b"e4", b"line\n\x00"])
        assert sync_store.read_capped("log") == expected
        assert await async_store.read_capped("log") == expected


@pytest.mark.parametrize("backend_kind", ["memory", "file"])
async def test_read_capped_missing_key_returns_zero_and_empty(backend_kind: str, tmp_path: "Path") -> None:
    """A log that was never appended reads as ``(0, [])``."""
    with ExitStack() as stack:
        sync_store, async_store = _capped_stores(backend_kind, tmp_path, stack)
        assert sync_store.read_capped("absent") == (0, [])
        assert await async_store.read_capped("absent") == (0, [])
        assert sync_store.delete_capped("absent") is False


@pytest.mark.parametrize("backend_kind", ["memory", "file"])
def test_append_capped_refreshes_ttl_and_expired_log_restarts(backend_kind: str, tmp_path: "Path") -> None:
    """Each append refreshes the log TTL; an expired log reads as missing and restarts at 1."""
    now = [1000.0]
    with ExitStack() as stack:
        sync_store, _ = _capped_stores(backend_kind, tmp_path, stack, clock=lambda: now[0])
        sync_store.append_capped("log", b"a", maxlen=4, ttl=10.0)
        now[0] += 8.0
        sync_store.append_capped("log", b"b", maxlen=4, ttl=10.0)
        now[0] += 8.0
        assert sync_store.read_capped("log") == (2, [b"a", b"b"])
        now[0] += 20.0
        assert sync_store.read_capped("log") == (0, [])
        assert sync_store.append_capped("log", b"c", maxlen=4, ttl=10.0) == 1


@pytest.mark.parametrize("backend_kind", ["memory", "file"])
async def test_delete_capped_removes_log_and_sequence(backend_kind: str, tmp_path: "Path") -> None:
    """Deleting a log removes its entries and restarts its sequence."""
    with ExitStack() as stack:
        sync_store, async_store = _capped_stores(backend_kind, tmp_path, stack)
        sync_store.append_capped("log", b"a", maxlen=2)
        assert sync_store.delete_capped("log") is True
        assert sync_store.read_capped("log") == (0, [])
        assert await async_store.append_capped("log", b"b", maxlen=2) == 1
        assert await async_store.delete_capped("log") is True


def test_capped_calls_bypass_l1(tmp_path: "Path") -> None:
    """Capped logs never write the L1 tier."""
    with ExitStack() as stack:
        seg = stack.enter_context(_shm_segment("vtb-test-capl1"))
        store = SyncCacheStore("memory://", l1_url=f"shm://{seg}", key_prefix="vtb:capped:")
        store.append_capped("log", b"a", maxlen=2)
        assert store.read_capped("log") == (1, [b"a"])
        assert store._l1 is not None
        assert store._l1.stats().hits == 0
        assert store._l1.get("log") is None
        store.close()


async def test_append_capped_rejects_shm_and_non_positive_maxlen(tmp_path: "Path") -> None:
    """``shm://`` cannot hold a capped log, and ``maxlen`` must be positive."""
    with _shm_segment("vtb-test-capshm") as seg:
        store = SyncCacheStore(f"shm://{seg}")
        with pytest.raises(ValueError, match="capped append requires"):
            store.append_capped("log", b"a", maxlen=2)
        with pytest.raises(ValueError, match="capped append requires"):
            store.read_capped("log")
        async_store = AsyncCacheStore(f"shm://{seg}")
        with pytest.raises(ValueError, match="capped append requires"):
            await async_store.append_capped("log", b"a", maxlen=2)
        store.close()
        await async_store.aclose()
    memory = SyncCacheStore("memory://")
    with pytest.raises(ValueError, match="maxlen"):
        memory.append_capped("log", b"a", maxlen=0)


def test_append_capped_with_non_positive_default_ttl_is_noop() -> None:
    """A store whose default TTL is not positive stores nothing and returns sequence 0."""
    store = SyncCacheStore("memory://", default_ttl=0)
    assert store.append_capped("log", b"a", maxlen=2) == 0
    assert store.read_capped("log") == (0, [])


async def test_append_capped_driver_script_arguments() -> None:
    """Redis and Valkey stores append with one script call over hash-tagged keys and relay to ``channel``."""
    sync_store = SyncCacheStore("memory://", key_prefix="vtb:capped:", default_ttl=2.5)
    driver = _RecordingDriver()
    sync_store._state = None
    sync_store._driver = cast("Any", driver)
    assert sync_store.append_capped("log", b"v", maxlen=8, channel="relay:t") == 7
    script, keys, args = driver.calls[-1]
    assert "INCR" in script and "PUBLISH" in script
    assert keys == ("{vtb:capped:log}:log", "{vtb:capped:log}:seq")
    assert args == (b"v", 8, 2500, "relay:t")
    assert sync_store.read_capped("log") == (3, [b"a", b"b"])
    assert len([call for call in driver.calls if call[0] != "command"]) == 2
    assert sync_store.delete_capped("log") is True
    assert driver.calls[-1][1] == ("DEL", "{vtb:capped:log}:log", "{vtb:capped:log}:seq")

    async_driver = _AsyncRecordingDriver()
    async_store = AsyncCacheStore.from_driver(cast("Any", async_driver), key_prefix="vtb:capped:", capacity=0)
    assert await async_store.append_capped("log", b"v", maxlen=4) == 7
    assert async_driver.calls[-1][2] == (b"v", 4, 0, "")
    assert await async_store.read_capped("log") == (3, [b"a", b"b"])


def test_append_capped_is_atomic_across_threads() -> None:
    """Eight threads appending 1,000 entries each get distinct sequences and a correctly trimmed log."""
    import threading

    store = SyncCacheStore("memory://")
    seqs: list[list[int]] = [[] for _ in range(8)]

    def worker(index: int) -> None:
        for n in range(1000):
            seqs[index].append(store.append_capped("log", b"%d:%d" % (index, n), maxlen=64))

    threads = [threading.Thread(target=worker, args=(index,)) for index in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    flat = sorted(seq for chunk in seqs for seq in chunk)
    assert flat == list(range(1, 8001))
    last, entries = store.read_capped("log")
    assert last == 8000
    assert len(entries) == 64


@pytest.mark.parametrize("flavor", ["sync", "async"])
async def test_object_store_add_claims_a_key_once(flavor: str, tmp_path: "Path") -> None:
    """Object-store ``add`` uses a conditional create, so a second claim of a live key fails."""
    root = tmp_path / f"store-{uuid.uuid4().hex[:8]}"
    root.mkdir()
    now = [100.0]
    if flavor == "sync":
        store = SyncCacheStore(f"file://{root}", _clock=lambda: now[0])
        assert store.add("slot", b"a", ttl=5.0) is True
        assert store.add("slot", b"b", ttl=5.0) is False
        now[0] += 10.0
        assert store.add("slot", b"c", ttl=5.0) is True
        assert store.get("slot") == b"c"
        return
    async_store = AsyncCacheStore(f"file://{root}", _clock=lambda: now[0])
    assert await async_store.add("slot", b"a", ttl=5.0) is True
    assert await async_store.add("slot", b"b", ttl=5.0) is False
    now[0] += 10.0
    assert await async_store.add("slot", b"c", ttl=5.0) is True
    assert await async_store.get("slot") == b"c"


@pytest.mark.parametrize("url_suffix", ["memory://", "file", "sqlite:///:memory:"])
async def test_relay_listener_rejects_non_driver_schemes(url_suffix: str, tmp_path: "Path") -> None:
    """Only Redis and Valkey stores can relay; memory, object, and SQL stores refuse."""
    url = f"file://{tmp_path}" if url_suffix == "file" else url_suffix
    store = AsyncCacheStore(url)
    try:
        with pytest.raises(ValueError, match="relay_listener"):
            await anext(store.relay_listener("vtb:*"))
    finally:
        await store.aclose()


class _RacingSyncObjectStore:
    """Object-store proxy forcing two threads to reclaim one expired object in the losing order.

    Both threads read the expired object before either writes; every write by the ``loser``
    thread except its first ``if_not_exists`` attempt waits until the ``winner`` has returned.
    """

    def __init__(self, inner: Any) -> None:
        import threading

        self._inner = inner
        self._reads = threading.Barrier(2, timeout=5.0)
        self._seen: set[str] = set()
        self.winner_done = threading.Event()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def _thread(self) -> str:
        import threading

        return threading.current_thread().name

    def get(self, path: str, **kwargs: Any) -> bytes:
        name = self._thread()
        if name in {"winner", "loser"} and name not in self._seen:
            self._seen.add(name)
            self._reads.wait()
        return cast("bytes", self._inner.get(path, **kwargs))

    def put(self, path: str, data: bytes, **kwargs: Any) -> Any:
        if self._thread() == "loser" and not kwargs.get("if_not_exists"):
            self.winner_done.wait(timeout=5.0)
        return self._inner.put(path, data, **kwargs)

    def delete(self, path: str) -> None:
        if self._thread() == "loser":
            self.winner_done.wait(timeout=5.0)
        self._inner.delete(path)


class _RacingAsyncObjectStore:
    """Async counterpart of ``_RacingSyncObjectStore`` keyed by task name."""

    def __init__(self, inner: Any) -> None:
        import asyncio

        self._inner = inner
        self._reads = asyncio.Barrier(2)
        self._seen: set[str] = set()
        self.winner_done = asyncio.Event()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def _task(self) -> str:
        import asyncio

        task = asyncio.current_task()
        return task.get_name() if task is not None else ""

    async def get(self, path: str, **kwargs: Any) -> bytes:
        import asyncio

        name = self._task()
        if name in {"winner", "loser"} and name not in self._seen:
            self._seen.add(name)
            await asyncio.wait_for(self._reads.wait(), 5.0)
        return cast("bytes", await self._inner.get(path, **kwargs))

    async def put(self, path: str, data: bytes, **kwargs: Any) -> Any:
        import asyncio

        if self._task() == "loser" and not kwargs.get("if_not_exists"):
            await asyncio.wait_for(self.winner_done.wait(), 5.0)
        return await self._inner.put(path, data, **kwargs)

    async def delete(self, path: str) -> None:
        import asyncio

        if self._task() == "loser":
            await asyncio.wait_for(self.winner_done.wait(), 5.0)
        await self._inner.delete(path)


@pytest.mark.parametrize("object_backend", ["file", "memory"])
def test_object_store_add_race_on_expired_key_has_one_winner(object_backend: str, tmp_path: "Path") -> None:
    """Two threads reclaiming one expired key: exactly one ``add`` wins and its value survives."""
    import threading

    from vertebra.storage import SyncObjectStore

    root = tmp_path / "store"
    root.mkdir()
    now = [100.0]
    store = SyncCacheStore(f"file://{root}", _clock=lambda: now[0])
    if object_backend == "memory":
        store._store = SyncObjectStore(f"memory://race-{uuid.uuid4().hex[:8]}")
    assert store.add("slot", b"old", ttl=5.0) is True
    now[0] += 10.0
    racing = _RacingSyncObjectStore(store._store)
    store._store = cast("Any", racing)
    results: dict[str, bool] = {}

    def claim(name: str) -> None:
        results[name] = store.add("slot", name.encode(), ttl=60.0)
        if name == "winner":
            racing.winner_done.set()

    threads = [threading.Thread(target=claim, args=(name,), name=name) for name in ("loser", "winner")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10.0)
    assert results == {"winner": True, "loser": False}
    assert store.get("slot") == b"winner"
    store.close()


@pytest.mark.parametrize("object_backend", ["file", "memory"])
async def test_async_object_store_add_race_on_expired_key_has_one_winner(object_backend: str, tmp_path: "Path") -> None:
    """Two tasks reclaiming one expired key: exactly one ``add`` wins and its value survives."""
    import asyncio

    from vertebra.storage import AsyncObjectStore

    root = tmp_path / "store"
    root.mkdir()
    now = [100.0]
    store = AsyncCacheStore(f"file://{root}", _clock=lambda: now[0])
    if object_backend == "memory":
        store._store = AsyncObjectStore(f"memory://race-{uuid.uuid4().hex[:8]}")
    assert await store.add("slot", b"old", ttl=5.0) is True
    now[0] += 10.0
    racing = _RacingAsyncObjectStore(store._store)
    store._store = cast("Any", racing)

    async def claim(name: str) -> bool:
        added = await store.add("slot", name.encode(), ttl=60.0)
        if name == "winner":
            racing.winner_done.set()
        return added

    loser = asyncio.create_task(claim("loser"), name="loser")
    winner = asyncio.create_task(claim("winner"), name="winner")
    assert list(await asyncio.wait_for(asyncio.gather(winner, loser), 10.0)) == [True, False]
    assert await store.get("slot") == b"winner"
    await store.aclose()


@pytest.mark.parametrize("flavor", ["sync", "async"])
@pytest.mark.parametrize("backend_kind", ["memory", "resp", "file"])
async def test_append_capped_keeps_retained_entries_while_log_ttl_is_refreshed(
    backend_kind: str, flavor: str, tmp_path: "Path", resp3_server: "Resp3FakeServer"
) -> None:
    """Appends at t=0 and t=50 with ``ttl=60`` both read back at t=70 and expire together at t=111."""
    now = [1000.0]
    resp3_server.clock = lambda: now[0]
    with ExitStack() as stack:
        if backend_kind == "resp":
            sync_store = SyncCacheStore(resp3_server.redis_url, key_prefix="vtb:capped:")
            async_store = AsyncCacheStore(resp3_server.redis_url, key_prefix="vtb:capped:")
        else:
            sync_store, async_store = _capped_stores(backend_kind, tmp_path, stack, clock=lambda: now[0])
        if flavor == "sync":
            sync_store.append_capped("log", b"a", maxlen=4, ttl=60.0)
            now[0] += 50.0
            sync_store.append_capped("log", b"b", maxlen=4, ttl=60.0)
            now[0] += 20.0
            assert sync_store.read_capped("log") == (2, [b"a", b"b"])
            now[0] += 41.0
            assert sync_store.read_capped("log") == (0, [])
        else:
            await async_store.append_capped("log", b"a", maxlen=4, ttl=60.0)
            now[0] += 50.0
            await async_store.append_capped("log", b"b", maxlen=4, ttl=60.0)
            now[0] += 20.0
            assert await async_store.read_capped("log") == (2, [b"a", b"b"])
            now[0] += 41.0
            assert await async_store.read_capped("log") == (0, [])
        sync_store.close()
        await async_store.aclose()


def test_memory_cache_skips_clock_when_ttl_absent_and_under_capacity() -> None:
    """Memory cache skips ``clock()`` for no-TTL operations below capacity and calls it for TTL or eviction."""
    now = [100.0]
    clock_calls = [0]

    def counting_clock() -> float:
        clock_calls[0] += 1
        return now[0]

    store = SyncCacheStore("memory://", capacity=2, _clock=counting_clock)
    try:
        state = store._state
        assert state is not None
        assert type(state.lock) is type(threading.Lock())

        store.set("a", b"1")
        store.set("b", b"2")
        assert store.get("a") == b"1"
        assert store.get("missing") is None
        assert store.has("a") is True
        assert store.has("missing") is False
        assert state.get_with_expiry("a") == (b"1", None)
        assert state.get_with_expiry("missing") is None
        store.set("a", b"1-updated")
        assert store.add("a", b"dup") is False
        assert store.delete("b") is True
        assert store.delete("missing") is False
        assert store.add("counter", b"10") is True
        assert store.incr("counter", 5) == 15
        store.set("a", b"drop", ttl=0.0)
        store.set("counter", b"drop", ttl=-1.0)
        assert clock_calls[0] == 0

        store.set("k1", b"v1")
        store.set("k2", b"v2")
        assert clock_calls[0] == 0

        store.set("k3", b"v3")
        assert clock_calls[0] == 1
        assert store.get("k1") is None
        assert store.get("k2") == b"v2"
        assert store.get("k3") == b"v3"
        assert clock_calls[0] == 1

        store.set("expiring", b"v", ttl=5.0)
        calls_after_ttl_set = clock_calls[0]
        assert calls_after_ttl_set >= 2
        assert store.get("expiring") == b"v"
        assert clock_calls[0] == calls_after_ttl_set + 1

        now[0] += 6.0
        assert store.get("expiring") is None
        assert clock_calls[0] == calls_after_ttl_set + 2
    finally:
        store.close()


def test_memory_cache_has_does_not_promote_lru_recency() -> None:
    """Calling ``has`` (``record_stats=False``) does not promote LRU recency or mutate hit/miss stats."""
    store = SyncCacheStore("memory://", capacity=2)
    try:
        state = store._state
        assert state is not None
        store.set("k1", b"v1")
        store.set("k2", b"v2")

        assert store.has("k1") is True
        assert state.has("k1") is True

        store.set("k3", b"v3")

        assert store.get("k1") is None
        assert store.get("k2") == b"v2"
        assert store.get("k3") == b"v3"

        snapshot = store.stats()
        assert snapshot.evictions == 1
        assert snapshot.hits == 2
        assert snapshot.misses == 1
    finally:
        store.close()


@pytest.mark.parametrize(
    ("initial_ttl", "overwrite_ttl"),
    [
        pytest.param(None, None, id="no-ttl-to-no-ttl"),
        pytest.param(5.0, None, id="ttl-cleared-on-overwrite"),
        pytest.param(None, 10.0, id="no-ttl-to-ttl"),
        pytest.param(5.0, 10.0, id="ttl-replaced-on-overwrite"),
    ],
)
def test_memory_cache_overwrite_mutates_entry_in_place_and_refreshes_lru(
    initial_ttl: float | None,
    overwrite_ttl: float | None,
) -> None:
    """Overwriting at exact capacity mutates ``_MemoryEntry`` in place, refreshes LRU order, and updates expiry."""
    now = [100.0]
    store = SyncCacheStore("memory://", capacity=2, _clock=lambda: now[0])
    try:
        state = store._state
        assert state is not None

        store.set("k1", b"v1", ttl=initial_ttl)
        store.set("k2", b"v2")
        entry_before = state.entries["k1"]

        store.set("k1", b"v1-updated", ttl=overwrite_ttl)

        assert state.entries["k1"] is entry_before
        assert list(state.entries.keys()) == ["k2", "k1"]
        assert store.stats().evictions == 0
        assert len(state.entries) == 2

        if overwrite_ttl is None:
            assert entry_before.expires_at is None
            now[0] += 100.0
            assert store.get("k1") == b"v1-updated"
        else:
            now[0] += 5.0
            assert store.get("k1") == b"v1-updated"
            now[0] += 6.0
            assert store.get("k1") is None
    finally:
        store.close()


def test_memory_cache_concurrent_operations_no_deadlock_under_lock() -> None:
    """Concurrent threads exercising all memory cache operations complete without deadlocks under ``threading.Lock``."""
    worker_count = 8
    iterations = 200
    store = SyncCacheStore("memory://", capacity=32)
    try:
        state = store._state
        assert state is not None
        assert type(state.lock) is type(threading.Lock())

        barrier = threading.Barrier(worker_count, timeout=5.0)

        def worker(worker_id: int) -> None:
            barrier.wait()
            for step in range(iterations):
                key = f"k:{(worker_id + step) % 40}"
                store.set(key, f"{worker_id}:{step}".encode(), ttl=60.0 if step % 3 == 0 else None)
                store.get(key)
                store.has(key)
                store.add(f"add:{step % 16}", b"v", ttl=30.0 if step % 2 == 0 else None)
                store.touch(key, ttl=None if step % 4 == 0 else 45.0)
                store.incr("shared_counter", 1)
                if step % 5 == 0:
                    store.delete(f"k:{(step + 1) % 40}")
                if step % 25 == 0:
                    store.stats()

        with ThreadPoolExecutor(max_workers=worker_count) as pool:
            futures = [pool.submit(worker, idx) for idx in range(worker_count)]
            for future in futures:
                future.result(timeout=10.0)

        assert store.get("shared_counter") == str(worker_count * iterations).encode("utf-8")
    finally:
        store.close()


@pytest.mark.parametrize(
    ("payload", "deadline"),
    [
        (b"", None),
        (b"cached-value", None),
        (b"\x00\x01\xfe\xffbinary", 123.45),
    ],
)
@pytest.mark.parametrize("buffer_kind", ["bytes", "bytearray", "memoryview", "sliced_memoryview"])
def test_cache_envelope_roundtrip_and_buffer_types(
    payload: bytes,
    deadline: float | None,
    buffer_kind: str,
) -> None:
    """Envelope encoding writes magic plus msgpack in one buffer and decoding accepts memoryview inputs."""
    encoded = _encode_envelope(payload, deadline)
    assert encoded == _ENVELOPE_MAGIC + encode_msgpack_bytes((deadline, payload))

    raw_input: bytes | bytearray | memoryview
    if buffer_kind == "bytes":
        raw_input = encoded
    elif buffer_kind == "bytearray":
        raw_input = bytearray(encoded)
    elif buffer_kind == "memoryview":
        raw_input = memoryview(encoded)
    else:
        raw_input = memoryview(b"PAD" + encoded + b"END")[3 : 3 + len(encoded)]

    decoded_deadline, decoded_payload = _decode_envelope(raw_input)
    assert decoded_deadline == deadline
    assert decoded_payload == payload
    if isinstance(raw_input, memoryview):
        assert bytes(raw_input) == encoded


@pytest.mark.parametrize(
    "bad_frame",
    [
        b"",
        _ENVELOPE_MAGIC[:-1],
        b"VTBSTORE\x02" + encode_msgpack_bytes((None, b"x")),
        b"BADMAGIC!" + encode_msgpack_bytes((123.45, b"x")),
        memoryview(b"BADMAGIC!" + encode_msgpack_bytes((None, b"x"))),
        memoryview(_ENVELOPE_MAGIC[:4]),
    ],
)
def test_cache_envelope_rejects_truncated_or_bad_magic(bad_frame: bytes | memoryview) -> None:
    """Truncated or bad-magic envelopes raise ``ValueError`` for bytes and memoryview inputs."""
    with pytest.raises(ValueError, match="Invalid cache object envelope magic or version"):
        _decode_envelope(bad_frame)


async def test_driver_cache_capacity_renewal_and_snapshot() -> None:
    now = [10.0]
    disabled = AsyncCacheStore.from_driver(capacity=0)
    await disabled.set("a", b"old")
    assert await disabled.set_if_absent("a", b"new")
    assert await disabled.get("a") is None
    assert disabled.l1_snapshot() == {}

    cache = AsyncCacheStore.from_driver(capacity=2, key_prefix="p:", _clock=lambda: now[0])
    assert await cache.set_if_absent("a", b"1")
    assert not await cache.set_if_absent("a", b"2")
    await cache.set("b", b"2")
    assert await cache.get_and_renew("a", renew_for=4, renew_only_expiring=True) == b"1"
    assert await cache.remaining_ttl("a") is None
    await cache.set("c", b"3")
    assert list(cache.l1_snapshot()) == ["p:a", "p:c"]
    assert await cache.get_and_renew("a", renew_for=2) == b"1"
    now[0] += 1
    assert await cache.remaining_ttl("a") == 1
    assert await cache.get_and_renew("a", renew_for=4, renew_only_expiring=True) == b"1"
    snapshot = cache.l1_snapshot()
    assert snapshot["p:a"] == (b"1", 15.0)
    now[0] = 15
    assert cache.l1_snapshot() == {"p:c": (b"3", None)}
    assert "p:a" in snapshot


async def test_injected_cache_does_not_retain_failed_writes_or_expired_reads() -> None:
    class Driver:
        def __init__(self) -> None:
            self.calls: list[tuple[str, bytes, int | None, bool]] = []

        async def set(self, key: str, value: bytes, *, px: int | None = None, nx: bool = False) -> bool:
            self.calls.append((key, value, px, nx))
            if not nx:
                raise ConnectionError
            return True

        async def get(self, key: str) -> bytes:
            return b"expiring"

        async def pttl(self, key: str) -> int:
            return -2

        async def execute_pipeline(self, commands: list[tuple[object, ...]]) -> list[object]:
            replies: list[object] = []
            for cmd in commands:
                if cmd[0] == "GET":
                    replies.append(await self.get(str(cmd[1])))
                elif cmd[0] == "PTTL":
                    replies.append(await self.pttl(str(cmd[1])))
            return replies

    driver = Driver()
    cache = AsyncCacheStore.from_driver(cast("Any", driver), key_prefix="p:")
    assert cache.driver is cast("Any", driver)
    assert await cache.set_if_absent("a", b"1", ttl=0.25)
    assert driver.calls == [("p:a", b"1", 250, True)]
    assert await cache.get("a") == b"1"
    cache.invalidate_l1([b"p:a"])
    assert await cache.get("a") is None
    with pytest.raises(ConnectionError):
        await cache.set("b", b"2")
    assert not cache.l1_snapshot()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_shm_l1_invalidation_ring_across_handles(mode: str) -> None:
    """Mutations in one ``shm://`` handle evict stale L1 entries in sibling handles across lookups."""
    broker = LeaseBroker(16, 4)
    with _shm_segment("vtb-shm-l1-inv") as seg:
        url = f"shm://{seg}"
        if mode == "sync":
            store_a: Any = SyncCacheStore(url, l1_url="memory://", key_prefix="ns-a:", broker=broker)
            store_b: Any = SyncCacheStore(url, l1_url="memory://", key_prefix="ns-a:", broker=broker)
            other_ns: Any = SyncCacheStore(url, l1_url="memory://", key_prefix="ns-b:", broker=broker)
        else:
            store_a = AsyncCacheStore(url, l1_url="memory://", key_prefix="ns-a:", broker=broker)
            store_b = AsyncCacheStore(url, l1_url="memory://", key_prefix="ns-a:", broker=broker)
            other_ns = AsyncCacheStore(url, l1_url="memory://", key_prefix="ns-b:", broker=broker)

        async def _call(obj: Any, method: str, *args: Any, **kwargs: Any) -> Any:
            fn = getattr(obj, method)
            result = fn(*args, **kwargs)
            if mode == "async":
                return await result
            return result

        try:
            await _call(store_a, "set", "k1", b"v1")
            await _call(store_a, "set", "k2", b"v2")
            await _call(store_a, "set", "user:", b"root")
            await _call(store_a, "set", "user:1", b"u1")
            await _call(store_a, "set", "user:2", b"u2")
            await _call(store_a, "set", "other:1", b"o1")
            await _call(store_a, "incr", "counter", 1)

            await _call(other_ns, "set", "k1", b"other-v1")
            await _call(other_ns, "set", "user:1", b"other-u1")
            await _call(other_ns, "set", "other:1", b"other-o1")

            assert await _call(
                store_b, "get_many", ["k1", "k2", "user:", "user:1", "user:2", "other:1", "counter"]
            ) == {
                "k1": b"v1",
                "k2": b"v2",
                "user:": b"root",
                "user:1": b"u1",
                "user:2": b"u2",
                "other:1": b"o1",
                "counter": b"1",
            }
            assert await _call(other_ns, "get_many", ["k1", "user:1", "other:1"]) == {
                "k1": b"other-v1",
                "user:1": b"other-u1",
                "other:1": b"other-o1",
            }

            await _call(store_a, "set", "k1", b"v1-updated")
            assert await _call(store_a, "get", "k1") == b"v1-updated"
            assert await _call(store_b, "get", "k1") == b"v1-updated"
            assert await _call(other_ns, "get", "k1") == b"other-v1"

            await _call(store_a, "set", "user:", b"root-updated")
            assert await _call(store_b, "get", "user:") == b"root-updated"
            l1_hit = store_b._l1._state.get_with_expiry("user:1", record_stats=False)
            assert l1_hit is not None and l1_hit[0] == b"u1"

            assert await _call(store_a, "delete", "k2") is True
            assert await _call(store_a, "has", "k2") is False
            assert await _call(store_b, "has", "k2") is False
            assert await _call(store_b, "get", "k2") is None

            assert await _call(store_a, "incr", "counter", 4) == 5
            assert await _call(store_b, "get_many", ["counter", "other:1"]) == {
                "counter": b"5",
                "other:1": b"o1",
            }

            assert await _call(store_a, "delete_prefix", "user:") == 3
            assert await _call(other_ns, "get", "user:1") == b"other-u1"
            assert await _call(store_b, "get", "user:1") is None
            assert await _call(store_b, "get", "user:2") is None
            assert await _call(store_b, "get", "user:") is None
            assert await _call(store_b, "get", "other:1") == b"o1"

            await _call(store_a, "clear")
            assert await _call(other_ns, "get", "other:1") == b"other-o1"
            assert await _call(store_b, "get", "other:1") is None
            assert await _call(store_b, "has", "counter") is False

            await _call(store_b, "set", "local-check", b"val")
            assert await _call(store_b, "get", "local-check") == b"val"
            store_b.invalidate_l1(["local-check"])
            assert store_b._l1._state.get_with_expiry("local-check", record_stats=False) is None

            raw_handle = SharedCache(seg, capacity_bytes=65536, max_entries=2048)
            try:
                raw_handle.attach_lease_table(broker)
                await _call(store_b, "set", "clear-all", b"live")
                assert await _call(store_b, "get", "clear-all") == b"live"
                raw_handle.drain_invalidations()
                raw_handle.clear()
                assert await _call(store_b, "get", "clear-all") is None
            finally:
                raw_handle.close()
        finally:
            if mode == "sync":
                other_ns.close()
                store_b.close()
                store_a.close()
            else:
                await other_ns.aclose()
                await store_b.aclose()
                await store_a.aclose()


def test_shm_invalidation_wire_frames_distinguish_key_prefix_and_clear() -> None:
    """Rust ``SharedCache`` distinguishes exact key ``user:`` from prefix ``user:`` and ``clear()``."""
    broker = LeaseBroker(8, 2)
    with _shm_segment("vtb-shm-wire") as seg:
        cache = SharedCache(seg, capacity_bytes=65536, max_entries=64)
        try:
            cache.attach_lease_table(broker)
            assert cache.set(b"ns:user:", b"exact") is True
            assert cache.set(b"ns:user:1", b"child") is True
            assert cache.invalidate_prefix(b"ns:user:") == 2
            assert cache.set(b"ns:temp", b"1") is True
            cache.clear()
            assert cache.drain_invalidations() == [
                b"ns:user:",
                b"ns:user:1",
                b"\xffns:user:",
                b"ns:temp",
                b"",
            ]
        finally:
            cache.close()


async def test_shm_l1_default_broker_and_from_sync_invalidation() -> None:
    """Default ``LeaseBroker`` attachment evicts stale L1 entries across sync and async handles."""
    with _shm_segment("vtb-shm-def-broker") as seg:
        url = f"shm://{seg}"
        sync_a = SyncCacheStore(url, l1_url="memory://")
        async_from_sync = AsyncCacheStore.from_sync(sync_a)
        sync_b = SyncCacheStore(url, l1_url="memory://")
        try:
            sync_a.set("item", b"v1")
            assert sync_b.get("item") == b"v1"
            await async_from_sync.set("item", b"v2")
            assert sync_b.get("item") == b"v2"
            assert await async_from_sync.get("item") == b"v2"
        finally:
            sync_b.close()
            await async_from_sync.aclose()
            sync_a.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_shm_l1_pending_queue_bounded_collapses_to_full_clear(mode: str) -> None:
    """Verify sibling _pending_shm_invalidations bounds at 4096 and collapses to full L1 clear sentinel."""
    broker = LeaseBroker(16, 4)
    with _shm_segment("vtb-shm-pending-cap") as seg:
        url = f"shm://{seg}"
        if mode == "sync":
            store_a: Any = SyncCacheStore(url, l1_url="memory://", key_prefix="ns-cap:", broker=broker)
            store_b: Any = SyncCacheStore(url, l1_url="memory://", key_prefix="ns-cap:", broker=broker)
        else:
            store_a = AsyncCacheStore(url, l1_url="memory://", key_prefix="ns-cap:", broker=broker)
            store_b = AsyncCacheStore(url, l1_url="memory://", key_prefix="ns-cap:", broker=broker)

        async def _call(obj: Any, method: str, *args: Any, **kwargs: Any) -> Any:
            fn = getattr(obj, method)
            result = fn(*args, **kwargs)
            return await result if mode == "async" else result

        try:
            await _call(store_a, "set", "warm", b"v1")
            assert await _call(store_b, "get", "warm") == b"v1"
            assert await _call(store_a, "get", "warm") == b"v1"

            def _pump_batch(start: int, count: int) -> None:
                for i in range(start, start + count):
                    store_a._shm.set(f"ns-cap:k{i}", b"x")
                store_a._sync_shm_invalidations()

            for batch in range(105):
                _pump_batch(batch * 40, 40)

            assert len(store_b._pending_shm_invalidations) == 1
            assert store_b._pending_shm_invalidations[0] == b""
            assert len(store_b._pending_shm_invalidations) <= 4096

            await _call(store_a, "set", "warm", b"v2")
            assert await _call(store_b, "get", "warm") == b"v2"
            assert await _call(store_a, "get", "warm") == b"v2"
            assert await _call(store_a, "delete", "warm") is True
            assert await _call(store_a, "get", "warm") is None
            assert await _call(store_b, "get", "warm") is None
        finally:
            if mode == "sync":
                store_b.close()
                store_a.close()
            else:
                await store_b.aclose()
                await store_a.aclose()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_shm_l1_empty_prefix_delete_and_ring_overflow_evict_sibling_l1(mode: str) -> None:
    """Verify delete_prefix with count==0 and SHM ring overflow both evict stale sibling L1 entries."""
    broker = LeaseBroker(16, 4)
    with _shm_segment("vtb-shm-ovf-pref") as seg:
        url = f"shm://{seg}"
        if mode == "sync":
            store_a: Any = SyncCacheStore(url, l1_url="memory://", key_prefix="ns-ovf:", broker=broker)
            store_b: Any = SyncCacheStore(url, l1_url="memory://", key_prefix="ns-ovf:", broker=broker)
        else:
            store_a = AsyncCacheStore(url, l1_url="memory://", key_prefix="ns-ovf:", broker=broker)
            store_b = AsyncCacheStore(url, l1_url="memory://", key_prefix="ns-ovf:", broker=broker)

        async def _call(obj: Any, method: str, *args: Any, **kwargs: Any) -> Any:
            fn = getattr(obj, method)
            result = fn(*args, **kwargs)
            return await result if mode == "async" else result

        try:
            await _call(store_a, "set", "gone:1", b"v1")
            assert await _call(store_b, "get", "gone:1") == b"v1"
            assert store_a._shm.delete(b"ns-ovf:gone:1") is True
            store_b._pending_shm_invalidations.clear()
            assert store_a._shm.drain_invalidations() is not None
            assert store_b._l1._state.get_with_expiry("gone:1", record_stats=False) is not None

            assert await _call(store_a, "delete_prefix", "gone:") == 0
            assert await _call(store_b, "get", "gone:1") is None

            await _call(store_a, "set", "keep", b"stale")
            assert await _call(store_b, "get", "keep") == b"stale"
            store_b._pending_shm_invalidations.clear()
            [store_a._shm.set(f"ns-ovf:flood:{i}", b"1") for i in range(80)]
            assert store_a._shm.delete(b"ns-ovf:keep") is True
            [store_a._shm.set(f"ns-ovf:flood2:{i}", b"1") for i in range(80)]
            assert await _call(store_b, "get", "keep") is None
        finally:
            if mode == "sync":
                store_b.close()
                store_a.close()
            else:
                await store_b.aclose()
                await store_a.aclose()


def test_shm_l1_invalidation_drains_burst_over_64_and_isolates_segments() -> None:
    """Verify _sync_shm_invalidations drains >64 frames without dropping invalidations and isolates distinct SHM names."""
    broker = LeaseBroker(256, 4)
    with _shm_segment("vtb-shm-burst-a") as seg_a, _shm_segment("vtb-shm-burst-b") as seg_b:
        store_a1 = SyncCacheStore(f"shm://{seg_a}", l1_url="memory://", key_prefix="ns-iso:", broker=broker)
        store_a2 = SyncCacheStore(f"shm://{seg_a}", l1_url="memory://", key_prefix="ns-iso:", broker=broker)
        store_b = SyncCacheStore(f"shm://{seg_b}", l1_url="memory://", key_prefix="ns-iso:", broker=broker)
        try:
            store_a1.set("shared-k", b"a-v1")
            assert store_a2.get("shared-k") == b"a-v1"
            store_b.set("shared-k", b"b-v1")
            assert store_b.get("shared-k") == b"b-v1"

            store_a1.set("shared-k", b"a-v2")
            store_a2._sync_shm_invalidations()
            assert store_b._l1 is not None and store_b._l1._state is not None
            assert store_b._l1._state.get_with_expiry("shared-k", record_stats=False) is not None
            assert len(store_b._pending_shm_invalidations) == 0

            store_a2.set("target", b"old")
            assert store_a2.get("target") == b"old"
            for idx in range(70):
                store_a1.set(f"burst-{idx}", b"x")
            store_a1.set("target", b"new")
            store_a2._pending_shm_invalidations.clear()
            assert store_a2.get("target") == b"new"
        finally:
            store_b.close()
            store_a2.close()
            store_a1.close()


def test_sync_resp_backend_get_with_ttl_treats_pttl_minus_two_as_miss() -> None:
    """_SyncRespBackend.get_with_ttl returns None on PTTL == -2, 0.0 on PTTL == 0, and None TTL on PTTL == -1."""

    class _FakeSyncDriver:
        def __init__(self, pttl_value: int) -> None:
            self.pttl_value = pttl_value

        def get(self, key: str) -> bytes | None:
            _ = key
            return b"val"

        def pttl(self, key: str) -> int:
            _ = key
            return self.pttl_value

        def execute_pipeline(self, commands: list[tuple[object, ...]]) -> list[object]:
            return [b"val" if cmd[0] == "GET" else self.pttl_value for cmd in commands]

    expired_backend = _SyncRespBackend(
        cast("Any", _FakeSyncDriver(-2)),
        key_prefix="vtb:test:",
        default_ttl=None,
        capacity=16,
    )
    assert expired_backend.get_with_ttl("k") is None
    assert expired_backend._misses == 1
    assert expired_backend._hits == 0

    zero_backend = _SyncRespBackend(
        cast("Any", _FakeSyncDriver(0)),
        key_prefix="vtb:test:",
        default_ttl=None,
        capacity=16,
    )
    assert zero_backend.get_with_ttl("k") == (b"val", 0.0)
    assert zero_backend._hits == 1
    assert zero_backend._misses == 0

    persistent_backend = _SyncRespBackend(
        cast("Any", _FakeSyncDriver(-1)),
        key_prefix="vtb:test:",
        default_ttl=None,
        capacity=16,
    )
    assert persistent_backend.get_with_ttl("k") == (b"val", None)

    ttl_backend = _SyncRespBackend(
        cast("Any", _FakeSyncDriver(2500)),
        key_prefix="vtb:test:",
        default_ttl=None,
        capacity=16,
    )
    assert ttl_backend.get_with_ttl("k") == (b"val", 2.5)


def test_shm_l1_reads_hold_fanout_lock_across_drain_and_observe_writes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SHM L1 reads hold _SHM_FANOUT_LOCK across drain/fanout so concurrent readers never miss invalidations."""

    class _CountingLock:
        def __init__(self, inner: threading.Lock) -> None:
            self._inner = inner
            self._count_lock = threading.Lock()
            self.acquisitions = 0
            self.holder: int | None = None
            self.entering = threading.Event()

        def __enter__(self) -> bool:
            self.entering.set()
            acquired = self._inner.__enter__()
            with self._count_lock:
                self.acquisitions += 1
            self.holder = threading.get_ident()
            return acquired

        def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
            self.holder = None
            self._inner.__exit__(exc_type, exc, tb)

    broker = LeaseBroker(16, 4)
    with _shm_segment("vtb-shm-fanout") as seg:
        url = f"shm://{seg}"
        store_a = SyncCacheStore(url, l1_url="memory://", key_prefix="ns-lf:", broker=broker)
        store_b = SyncCacheStore(url, l1_url="memory://", key_prefix="ns-lf:", broker=broker)
        store_c = SyncCacheStore(url, l1_url="memory://", key_prefix="ns-lf:", broker=broker)
        try:
            store_b.set("k", b"v1")
            assert store_a.get("k") == b"v1"
            assert store_c.get("k") == b"v1"

            counter = _CountingLock(cache_sync._SHM_FANOUT_LOCK)
            monkeypatch.setattr(cache_sync, "_SHM_FANOUT_LOCK", counter)

            drain_entered = threading.Event()
            drain_release = threading.Event()
            held_during_drain: list[bool] = []
            backend_cls = type(store_a._backend)
            orig_drain = cast("Any", backend_cls).drain_invalidations
            gate_next = [True]

            def _gated_drain(self: Any) -> list[bytes]:
                if self is store_a._backend:
                    held_during_drain.append(counter.holder == threading.get_ident())
                frames: list[bytes] = orig_drain(self)
                if self is store_a._backend and frames and gate_next[0]:
                    gate_next[0] = False
                    drain_entered.set()
                    assert drain_release.wait(timeout=5.0)
                return frames

            monkeypatch.setattr(backend_cls, "drain_invalidations", _gated_drain)

            for _ in range(3):
                assert store_a.get("k") == b"v1"
            assert counter.acquisitions == 3
            assert held_during_drain
            assert all(held_during_drain)
            before_drain_count = len(held_during_drain)

            store_b.set("k", b"v2")
            with ThreadPoolExecutor(max_workers=2) as pool:
                fut_a = pool.submit(store_a.get, "k")
                try:
                    assert drain_entered.wait(timeout=5.0)
                    counter.entering.clear()
                    fut_c = pool.submit(store_c.get, "k")
                    assert counter.entering.wait(timeout=5.0)
                    assert not fut_c.done()
                finally:
                    drain_release.set()
                assert fut_a.result(timeout=5.0) == b"v2"
                assert fut_c.result(timeout=5.0) == b"v2"
            assert len(held_during_drain) > before_drain_count
            assert all(held_during_drain)
        finally:
            store_c.close()
            store_b.close()
            store_a.close()


async def test_resp_pipelined_async_get_many_and_single_rtt_get_with_ttl() -> None:
    """_AsyncRespBackend.get_many and sync/async get_with_ttl collapse to 1 pipeline RTT and honor -2 expiry."""

    class _PipelinedAsyncDriver:
        def __init__(self) -> None:
            self.pipeline_calls: list[list[tuple[object, ...]]] = []
            self.get_calls = 0
            self.pttl_calls = 0
            self.data: dict[str, tuple[bytes, int]] = {}

        async def get(self, key: str) -> bytes | None:
            self.get_calls += 1
            entry = self.data.get(key)
            return None if entry is None else entry[0]

        async def pttl(self, key: str) -> int:
            self.pttl_calls += 1
            entry = self.data.get(key)
            return -2 if entry is None else entry[1]

        async def execute_pipeline(self, commands: list[tuple[object, ...]]) -> list[object]:
            self.pipeline_calls.append(list(commands))
            replies: list[object] = []
            for cmd in commands:
                op = cmd[0]
                key = str(cmd[1])
                entry = self.data.get(key)
                if op == "GET":
                    replies.append(None if entry is None else entry[0])
                elif op == "PTTL":
                    replies.append(-2 if entry is None else entry[1])
            return replies

    class _PipelinedSyncDriver:
        def __init__(self, reply: list[object]) -> None:
            self.reply = reply
            self.pipeline_calls = 0
            self.get_calls = 0
            self.pttl_calls = 0

        def get(self, key: str) -> bytes | None:
            _ = key
            self.get_calls += 1
            return b"fallback"

        def pttl(self, key: str) -> int:
            _ = key
            self.pttl_calls += 1
            return 1000

        def execute_pipeline(self, commands: list[tuple[object, ...]]) -> list[object]:
            _ = commands
            self.pipeline_calls += 1
            return list(self.reply)

    driver = _PipelinedAsyncDriver()
    for idx in range(10):
        driver.data[f"p:k{idx}"] = (f"v{idx}".encode("ascii"), 5000)
    driver.data["p:expired"] = (b"stale", -2)
    driver.data["p:immortal"] = (b"forever", -1)

    async_backend = _AsyncRespBackend(
        cast("Any", driver), key_prefix="p:", default_ttl=None, capacity=32, is_valkey=False
    )
    keys = [f"k{idx}" for idx in range(10)]
    got = await async_backend.get_many(keys)
    assert got == {f"k{idx}": f"v{idx}".encode("ascii") for idx in range(10)}
    assert len(driver.pipeline_calls) == 1
    assert driver.get_calls == 0

    assert await async_backend.get_with_ttl("k0") == (b"v0", 5.0)
    assert await async_backend.get_with_ttl("expired") is None
    assert await async_backend.get_with_ttl("immortal") == (b"forever", None)
    assert len(driver.pipeline_calls) == 4
    assert driver.get_calls == 0
    assert driver.pttl_calls == 0

    sync_expired = _PipelinedSyncDriver([b"val", -2])
    sync_backend_expired = _SyncRespBackend(cast("Any", sync_expired), key_prefix="p:", default_ttl=None, capacity=16)
    assert sync_backend_expired.get_with_ttl("k") is None
    assert sync_expired.pipeline_calls == 1
    assert sync_expired.get_calls == 0
    assert sync_expired.pttl_calls == 0

    sync_live = _PipelinedSyncDriver([b"val", 2500])
    sync_backend_live = _SyncRespBackend(cast("Any", sync_live), key_prefix="p:", default_ttl=None, capacity=16)
    assert sync_backend_live.get_with_ttl("k") == (b"val", 2.5)
    assert sync_live.pipeline_calls == 1


def test_sync_cache_store_mutates_l2_before_l1_and_evicts_on_touch_miss() -> None:
    """SyncCacheStore mutates L2 before L1 so L2 errors leave L1 clean and touch misses evict stale L1."""
    store = SyncCacheStore("memory://", l1_url="memory://", capacity=16)
    assert store._l1 is not None
    try:
        store.set("a", b"initial")
        assert store._l1.get("a") == b"initial"

        def _fail_set(*_args: Any, **_kwargs: Any) -> None:
            raise ConnectionError("L2 write failed")

        store._set = _fail_set
        with pytest.raises(ConnectionError, match="L2 write failed"):
            store.set("a", b"uncommitted")
        with pytest.raises(ConnectionError, match="L2 write failed"):
            store.set("b", b"phantom")

        assert store._l1.get("a") == b"initial"
        assert store._l1.get("b") is None

        store._backend.delete("a")
        assert store._l1.get("a") == b"initial"
        assert store.touch("a", ttl=30.0) is False
        assert store._l1.get("a") is None
    finally:
        store.close()


async def test_object_backend_delete_uses_header_range_and_incr_uses_cas_retries() -> None:
    """ObjectBackend.delete reads only header bytes via get_range and incr retries CAS via if_match."""
    now = [100.0]
    payload_1mb = b"x" * (1024 * 1024)

    class _SpySyncStore:
        def __init__(self, inner: SyncObjectStore) -> None:
            self._inner = inner
            self.get_calls = 0
            self.get_range_calls = 0
            self.inject_conflicts = 0

        def head(self, path: str) -> Any:
            return self._inner.head(path)

        def get(self, path: str) -> bytes:
            self.get_calls += 1
            return self._inner.get(path)

        def get_range(self, path: str, offset: int, length: int) -> bytes:
            self.get_range_calls += 1
            return self._inner.get_range(path, offset, length)

        def put(self, path: str, data: bytes, **kwargs: Any) -> Any:
            if self.inject_conflicts > 0 and ("if_match" in kwargs or kwargs.get("if_not_exists")):
                self.inject_conflicts -= 1
                raise PreconditionError("simulated concurrent write")
            return self._inner.put(path, data, **kwargs)

        def delete(self, path: str) -> None:
            self._inner.delete(path)

        def close(self) -> None:
            self._inner.close()

    class _SpyAsyncStore:
        def __init__(self, inner: AsyncObjectStore) -> None:
            self._inner = inner
            self.get_calls = 0
            self.get_range_calls = 0
            self.inject_conflicts = 0

        async def head(self, path: str) -> Any:
            return await self._inner.head(path)

        async def get(self, path: str) -> bytes:
            self.get_calls += 1
            return await self._inner.get(path)

        async def get_range(self, path: str, offset: int, length: int) -> bytes:
            self.get_range_calls += 1
            return await self._inner.get_range(path, offset, length)

        async def put(self, path: str, data: bytes, **kwargs: Any) -> Any:
            if self.inject_conflicts > 0 and ("if_match" in kwargs or kwargs.get("if_not_exists")):
                self.inject_conflicts -= 1
                raise PreconditionError("simulated concurrent write")
            return await self._inner.put(path, data, **kwargs)

        async def delete(self, path: str) -> None:
            await self._inner.delete(path)

        def close(self) -> None:
            self._inner.close()

    sync_spy = _SpySyncStore(SyncObjectStore.from_memory())
    sync_cache = SyncCacheStore("memory://", _clock=lambda: now[0])
    sync_cache._store = cast("Any", sync_spy)
    try:
        sync_cache.set("big", payload_1mb, ttl=10.0)
        sync_spy.get_calls = 0
        sync_spy.get_range_calls = 0
        assert sync_cache.delete("big") is True
        assert sync_spy.get_range_calls == 1
        assert sync_spy.get_calls == 0

        sync_cache.set("exp", payload_1mb, ttl=5.0)
        now[0] = 110.0
        sync_spy.get_calls = 0
        sync_spy.get_range_calls = 0
        assert sync_cache.delete("exp") is False
        assert sync_spy.get_range_calls == 1
        assert sync_spy.get_calls == 0

        sync_spy.inject_conflicts = 2
        assert sync_cache.incr("counter", 3) == 3
        sync_spy.inject_conflicts = 2
        assert sync_cache.incr("counter", 4) == 7

        sync_cache.set("bad", b"not-an-int")
        sync_spy.get_calls = 0
        with pytest.raises(ValueError, match="invalid literal"):
            sync_cache.incr("bad", 1)
        assert sync_spy.get_calls == 1

        sync_spy.inject_conflicts = 20
        with pytest.raises(PreconditionError):
            sync_cache.incr("counter", 1)
    finally:
        sync_cache.close()

    async_spy = _SpyAsyncStore(AsyncObjectStore.from_memory())
    async_cache = AsyncCacheStore("memory://", _clock=lambda: now[0])
    async_cache._store = cast("Any", async_spy)
    try:
        await async_cache.set("big", payload_1mb, ttl=10.0)
        async_spy.get_calls = 0
        async_spy.get_range_calls = 0
        assert await async_cache.delete("big") is True
        assert async_spy.get_range_calls == 1
        assert async_spy.get_calls == 0

        async_spy.inject_conflicts = 2
        assert await async_cache.incr("counter", 5) == 5
        async_spy.inject_conflicts = 2
        assert await async_cache.incr("counter", 2) == 7
    finally:
        await async_cache.aclose()


@pytest.mark.parametrize("kind", ["memory", "object", "shm"])
async def test_incr_existing_backends(kind: str) -> None:
    """incr_existing preserves missing/expired absence, validates ints, supports delta 0/negative, and keeps TTL."""
    now = [500.0]
    with ExitStack() as stack:
        if kind == "memory":
            sync_store = SyncCacheStore("memory://", _clock=lambda: now[0])
            async_store = AsyncCacheStore("memory://", _clock=lambda: now[0])
        elif kind == "object":
            pytest.importorskip("vertebra.storage._native")
            sync_store = SyncCacheStore("memory://", _clock=lambda: now[0])
            sync_store._store = cast("Any", SyncObjectStore.from_memory())
            async_store = AsyncCacheStore("memory://", _clock=lambda: now[0])
            async_store._store = cast("Any", AsyncObjectStore.from_memory())
        else:
            seg_s = stack.enter_context(_shm_segment("vtb-incrs"))
            seg_a = stack.enter_context(_shm_segment("vtb-incra"))
            sync_store = SyncCacheStore(f"shm://{seg_s}")
            async_store = AsyncCacheStore(f"shm://{seg_a}")
        try:
            assert sync_store.incr_existing("missing", 1) is None
            assert sync_store.incr_existing("missing", 0) is None
            assert sync_store.get("missing") is None
            sync_store.set("k", b"10", ttl=15.0)
            assert sync_store.incr_existing("k", 0) == 10
            assert sync_store.incr_existing("k", 4) == 14
            assert sync_store.incr_existing("k", -20) == -6
            assert sync_store.get("k") == b"-6"
            sync_store.set("bad", b"xyz")
            with pytest.raises(ValueError, match="not a valid|invalid literal|integer"):
                sync_store.incr_existing("bad", 0)

            assert await async_store.incr_existing("missing", 1) is None
            assert await async_store.get("missing") is None
            await async_store.set("k", b"3", ttl=15.0)
            assert await async_store.incr_existing("k", 0) == 3
            assert await async_store.incr_existing("k", -5) == -2
            assert await async_store.get("k") == b"-2"
            await async_store.set("bad", b"xyz")
            with pytest.raises(ValueError, match="not a valid|invalid literal|integer"):
                await async_store.incr_existing("bad", 1)

            if kind in {"memory", "object"}:
                now[0] = 510.0
                assert sync_store.incr_existing("k", 1) == -5
                assert await async_store.incr_existing("k", 1) == -1
                now[0] = 515.0
                assert sync_store.incr_existing("k", 1) is None
                assert sync_store.get("k") is None
                assert await async_store.incr_existing("k", 1) is None
                assert await async_store.get("k") is None
        finally:
            sync_store.close()
            await async_store.aclose()


def test_incr_existing_concurrent_memory_with_l1_stays_consistent() -> None:
    """Concurrent incr_existing calls on memory+L1 keep L1 and L2 in lockstep and evict L1 on miss."""
    store = SyncCacheStore("memory://", l1_url="memory://", capacity=32)
    assert store._l1 is not None
    try:
        store.set("counter", b"0")
        workers = 8
        iters = 50
        barrier = threading.Barrier(workers)

        def _worker(_idx: int) -> None:
            barrier.wait(timeout=5.0)
            for _ in range(iters):
                res = store.incr_existing("counter", 1)
                assert res is not None

        with ThreadPoolExecutor(max_workers=workers) as pool:
            for fut in [pool.submit(_worker, i) for i in range(workers)]:
                fut.result(timeout=10.0)

        expected = str(workers * iters).encode("ascii")
        assert store._backend.get("counter") == expected
        assert store._l1.get("counter") == expected

        store._backend.delete("counter")
        assert store.incr_existing("counter", 1) is None
        assert store._l1.get("counter") is None
    finally:
        store.close()


async def test_resp_backend_incr_existing_uses_lua_script_and_maps_errors() -> None:
    """Sync and async RESP incr_existing invoke _INCR_EXISTING_SCRIPT, preserve TTL, and map int errors."""
    calls: list[tuple[str, tuple[str, ...], tuple[str, ...]]] = []

    class _ScriptDriver:
        def __init__(self, reply: Any) -> None:
            self.reply = reply

        def eval_script(self, script: str, keys: tuple[str, ...], args: tuple[str, ...]) -> Any:
            calls.append((script, keys, args))
            if isinstance(self.reply, Exception):
                raise self.reply
            return self.reply

    class _AsyncScriptDriver(_ScriptDriver):
        async def eval_script(self, script: str, keys: tuple[str, ...], args: tuple[str, ...]) -> Any:
            return super().eval_script(script, keys, args)

    sync_drv = _ScriptDriver(False)
    sync_be = _SyncRespBackend(cast("Any", sync_drv), key_prefix="p:", default_ttl=None, capacity=16)
    assert sync_be.incr_existing("k", 1) is None
    sync_drv.reply = [12, 2500]
    assert sync_be.incr_existing("k", 0) == (12, 2.5)
    sync_drv.reply = [-3, -1]
    assert sync_be.incr_existing("k", -15) == (-3, None)
    sync_drv.reply = [1, -2]
    assert sync_be.incr_existing("k", 1) == (1, 0.0)
    sync_drv.reply = RuntimeError("ERR value is not an integer or out of range")
    with pytest.raises(ValueError, match="not a valid integer"):
        sync_be.incr_existing("k", 1)
    assert all(script == _INCR_EXISTING_SCRIPT and keys == ("p:k",) for script, keys, _ in calls)

    async_drv = _AsyncScriptDriver(None)
    async_store = AsyncCacheStore.from_driver(cast("Any", async_drv), key_prefix="p:")
    assert await async_store.incr_existing("k", 2) is None
    async_drv.reply = [9, 1000]
    assert await async_store.incr_existing("k", 2) == 9
    async_drv.reply = RuntimeError("ERR value is not an integer or out of range")
    with pytest.raises(ValueError, match="not a valid integer"):
        await async_store.incr_existing("k", 1)


@pytest.mark.parametrize(
    ("encoded_deadline", "expected"),
    [
        (b"\xc0", (True, None)),
        (b"\x2a", (True, 42.0)),
        (b"\xff", (True, -1.0)),
        (b"\xcc\xc8", (True, 200.0)),
        (b"\xcd" + struct.pack(">H", 1000), (True, 1000.0)),
        (b"\xce" + struct.pack(">I", 1_700_000_000), (True, 1_700_000_000.0)),
        (b"\xcf" + struct.pack(">Q", 1_700_000_001), (True, 1_700_000_001.0)),
        (b"\xd0" + struct.pack(">b", -50), (True, -50.0)),
        (b"\xd1" + struct.pack(">h", -500), (True, -500.0)),
        (b"\xd2" + struct.pack(">i", -70_000), (True, -70_000.0)),
        (b"\xd3" + struct.pack(">q", -5_000_000_000), (True, -5_000_000_000.0)),
        (b"\xca" + struct.pack(">f", 1.5), (True, 1.5)),
        (b"\xcb" + struct.pack(">d", 123.25), (True, 123.25)),
        (b"\xcb\x00\x01", (False, None)),
        (b"\xa3bad", (False, None)),
    ],
)
def test_decode_envelope_deadline_int_tags_and_truncated_fallback(
    encoded_deadline: bytes,
    expected: tuple[bool, float | None],
) -> None:
    """_decode_envelope_deadline parses msgpack numeric tags and signals full-read fallback when incomplete."""
    assert _decode_envelope_deadline(_ENVELOPE_MAGIC + b"\x92" + encoded_deadline) == expected


def test_object_backend_delete_full_read_fallback_and_incr_etag_guards() -> None:
    """ObjectBackend falls back to full get on truncated headers, rejects etag=None, and retries head/get mismatches."""
    now = [100.0]

    class _GuardedStore:
        def __init__(self, inner: SyncObjectStore) -> None:
            self._inner = inner
            self.truncate_range = False
            self.drop_etag = False
            self.mismatch_once = False
            self.get_calls = 0
            self.head_calls = 0

        def head(self, path: str) -> Any:
            self.head_calls += 1
            meta = self._inner.head(path)
            if self.drop_etag:
                return SimpleNamespace(
                    etag=None,
                    version=meta.version,
                    last_modified=meta.last_modified,
                    size=meta.size,
                    sha256=meta.sha256,
                    md5=meta.md5,
                )
            if self.mismatch_once and self.head_calls == 2:
                self.mismatch_once = False
                return SimpleNamespace(
                    etag="stale-etag",
                    version=meta.version,
                    last_modified=meta.last_modified,
                    size=meta.size,
                    sha256=meta.sha256,
                    md5=meta.md5,
                )
            return meta

        def get(self, path: str) -> bytes:
            self.get_calls += 1
            return self._inner.get(path)

        def get_range(self, path: str, offset: int, length: int) -> bytes:
            raw = self._inner.get_range(path, offset, length)
            return raw[: len(_ENVELOPE_MAGIC) + 2] if self.truncate_range else raw

        def put(self, path: str, data: bytes, **kwargs: Any) -> Any:
            return self._inner.put(path, data, **kwargs)

        def delete(self, path: str) -> None:
            self._inner.delete(path)

        def close(self) -> None:
            self._inner.close()

    guarded = _GuardedStore(SyncObjectStore.from_memory())
    cache = SyncCacheStore("memory://", _clock=lambda: now[0])
    cache._store = cast("Any", guarded)
    try:
        cache.set("item", b"value", ttl=10.0)
        guarded.truncate_range = True
        assert cache.delete("item") is True
        assert guarded.get_calls == 1

        cache.set("cnt", b"1")
        guarded.get_calls = 0
        guarded.head_calls = 0
        guarded.mismatch_once = True
        assert cache.incr("cnt", 2) == 3
        assert guarded.get_calls == 2

        guarded.drop_etag = True
        with pytest.raises(PreconditionError, match="ETag"):
            cache.incr("cnt", 1)
        with pytest.raises(PreconditionError, match="ETag"):
            cache.incr_existing("cnt", 1)
    finally:
        cache.close()


def test_shm_incr_existing_concurrent_and_i64_overflow() -> None:
    """SHM incr_existing updates atomically across concurrent handles and raises ValueError on i64 overflow."""
    workers = 8
    steps = 50
    with _shm_segment("vtb-incr-race") as seg:
        url = f"shm://{seg}"
        stores = [SyncCacheStore(url) for _ in range(workers)]
        try:
            stores[0].set("counter", b"0", ttl=60.0)
            barrier = threading.Barrier(workers, timeout=5.0)

            def _bump(store: SyncCacheStore) -> list[int | None]:
                barrier.wait(timeout=5.0)
                return [store.incr_existing("counter", 1) for _ in range(steps)]

            with ThreadPoolExecutor(max_workers=workers) as pool:
                batches = list(pool.map(_bump, stores, timeout=5.0))

            observed = [val for batch in batches for val in batch]
            assert None not in observed
            assert sorted(cast("list[int]", observed)) == list(range(1, workers * steps + 1))
            assert stores[0].get("counter") == str(workers * steps).encode("ascii")

            max_i64 = (1 << 63) - 1
            min_i64 = -(1 << 63)
            stores[0].set("max", str(max_i64).encode("ascii"))
            with pytest.raises(ValueError, match="overflow|range|integer"):
                stores[0].incr_existing("max", 1)
            assert stores[0].get("max") == str(max_i64).encode("ascii")

            stores[0].set("min", str(min_i64).encode("ascii"))
            with pytest.raises(ValueError, match="overflow|range|integer"):
                stores[0].incr_existing("min", -1)
            assert stores[0].get("min") == str(min_i64).encode("ascii")
        finally:
            for store in stores:
                store.close()


async def test_resp_incr_uses_atomic_lua_and_object_delete_removes_expired_object() -> None:
    """Sync and async RESP incr use _INCR_WITH_TTL_SCRIPT with default_ttl and object delete removes expired entries."""
    calls: list[tuple[str, tuple[str, ...], tuple[str, ...]]] = []

    class _SyncIncrDriver:
        def eval_script(self, script: str, keys: tuple[str, ...], args: tuple[str, ...]) -> Any:
            calls.append((script, keys, args))
            return 5

    class _AsyncIncrDriver:
        async def eval_script(self, script: str, keys: tuple[str, ...], args: tuple[str, ...]) -> Any:
            calls.append((script, keys, args))
            return 8

    sync_be = _SyncRespBackend(cast("Any", _SyncIncrDriver()), key_prefix="p:", default_ttl=2.5, capacity=16)
    async_be = _AsyncRespBackend(
        cast("Any", _AsyncIncrDriver()), key_prefix="p:", default_ttl=2.5, capacity=16, is_valkey=False
    )
    assert sync_be.incr("hits", 5) == (5, 2.5)
    assert await async_be.incr("hits", 3) == (8, 2.5)
    assert calls == [
        (_INCR_WITH_TTL_SCRIPT, ("p:hits",), ("5", "2500")),
        (_INCR_WITH_TTL_SCRIPT, ("p:hits",), ("3", "2500")),
    ]

    now = [100.0]
    inner_store = SyncObjectStore.from_memory()
    cache = SyncCacheStore("memory://", _clock=lambda: now[0])
    cache._store = cast("Any", inner_store)
    try:
        cache.set("temp", b"value", ttl=5.0)
        obj_key = cast("Any", cache._backend)._object_key("temp")
        now[0] = 110.0
        assert cache.delete("temp") is False
        with pytest.raises(FileNotFoundError):
            inner_store.head(obj_key)
    finally:
        cache.close()
