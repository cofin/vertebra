"""Unit tests for RateLimitGuard token buckets, eviction, and SecurityPlugin rate-limit enforcement."""

import asyncio
import uuid
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

import pytest

from tests._support.http import status_route
from vertebra._testing import advance_rate_limiter_clock
from vertebra._vertebra import Request, SharedCache
from vertebra.cache import AsyncCacheStore
from vertebra.extensions.sqlspec.adapters.sqlite import SQLiteAsyncConfig, SQLiteSyncConfig
from vertebra.framework.app import Vertebra
from vertebra.framework.exceptions import TooManyRequestsException
from vertebra.framework.security import (
    MemoryRateLimitStore,
    RateLimitConfig,
    RateLimitGuard,
    RateLimitStore,
    SecurityConfig,
    SecurityPlugin,
)
from vertebra.framework.security.rate_limit import (
    CacheRateLimitStore,
    KVRateLimitStore,
    SQLSpecRateLimitStore,
    _hashed_bucket_key,
    resolve_rate_limit_store,
)
from vertebra.framework.stores import MemoryStore
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from collections.abc import Generator


def test_rate_limit_guard_refills_up_to_capacity_over_real_time() -> None:
    """RateLimitGuard refills tokens at refill_rate and caps available tokens at capacity."""
    limiter = RateLimitGuard(capacity=2, refill_rate=50.0)
    assert [limiter.allow("client") for _ in range(3)] == [True, True, False]
    assert limiter.remaining("client") == 0
    assert limiter.reset_after("client") > 0.0
    advance_rate_limiter_clock(limiter._native, 0.06)
    assert limiter.remaining("client") == 2
    assert limiter.reset_after("client") == 0.0
    assert [limiter.allow("client") for _ in range(3)] == [True, True, False]


def _limited_route(rate_limit: RateLimitConfig, path: str = "/limited") -> Any:
    """Return the compiled spec of a GET route behind a SecurityPlugin rate limit with no plugin-level exclusions."""
    plugin = SecurityPlugin(SecurityConfig(rate_limit=rate_limit, exclude_paths=()))
    return status_route(Vertebra(plugins=[plugin]), "GET", path)


def test_security_plugin_rate_limit_reports_seconds_until_next_token_and_keys_by_proxy_hop() -> None:
    """Exhaustion raises 429 with Retry-After set to the refill time of one token; another client is unaffected."""
    spec = _limited_route(RateLimitConfig(requests_per_window=2, window_seconds=45))
    first_client = Request.from_parts("GET", "/limited", b"", headers=[("x-forwarded-for", "203.0.113.7")])
    second_client = Request.from_parts("GET", "/limited", b"", headers=[("x-forwarded-for", "203.0.113.8")])
    assert [spec.invoker(first_client) for _ in range(2)] == [{"status": "ok"}] * 2
    with pytest.raises(TooManyRequestsException) as exc_info:
        spec.invoker(first_client)
    assert exc_info.value.status_code == 429
    assert exc_info.value.headers == {"Retry-After": "23"}
    assert spec.invoker(second_client) == {"status": "ok"}


def test_security_plugin_rate_limit_skips_limiter_excluded_paths() -> None:
    """Paths listed in RateLimitConfig.exclude_paths are never counted against the client."""
    rate_limit = RateLimitConfig(requests_per_window=1, window_seconds=60, exclude_paths=("/metrics",))
    spec = _limited_route(rate_limit, "/metrics")
    request = Request.from_parts("GET", "/metrics", b"", headers=[("x-forwarded-for", "203.0.113.7")])
    assert [spec.invoker(request) for _ in range(3)] == [{"status": "ok"}] * 3


@pytest.mark.parametrize(
    ("trusted_proxy_hops", "templates"),
    [
        pytest.param(1, [("x-forwarded-for", "198.51.100.{n}, 203.0.113.7")], id="leading-hop-rotated"),
        pytest.param(
            1,
            [("x-forwarded-for", "198.51.100.{n}"), ("x-forwarded-for", "203.0.113.7")],
            id="leading-field-line-rotated",
        ),
        pytest.param(2, [("x-forwarded-for", "198.51.100.{n}, 203.0.113.7, 10.0.0.1")], id="two-trusted-hops"),
        pytest.param(1, [("x-forwarded-for", "198.51.100.{n},, 203.0.113.7, ")], id="empty-hops-dropped"),
    ],
)
def test_security_plugin_rate_limit_ignores_hops_supplied_by_the_client(
    trusted_proxy_hops: int, templates: list[tuple[str, str]]
) -> None:
    """Rotating the forwarded-for entries a client prepends does not move its requests to another bucket."""
    rate_limit = RateLimitConfig(requests_per_window=2, window_seconds=60, trusted_proxy_hops=trusted_proxy_hops)
    spec = _limited_route(rate_limit)
    requests = [
        Request.from_parts("GET", "/limited", b"", headers=[(name, value.format(n=n)) for name, value in templates])
        for n in range(3)
    ]
    assert [spec.invoker(request) for request in requests[:2]] == [{"status": "ok"}] * 2
    with pytest.raises(TooManyRequestsException):
        spec.invoker(requests[2])


@pytest.mark.parametrize(
    ("rate_limit_kwargs", "templates"),
    [
        pytest.param({}, [], id="header-absent"),
        pytest.param({"key_header": None}, [("x-forwarded-for", "203.0.113.{n}")], id="key-header-disabled"),
        pytest.param({"trusted_proxy_hops": 2}, [("x-forwarded-for", "203.0.113.{n}")], id="fewer-hops-than-trusted"),
        pytest.param({}, [("x-forwarded-for", " , ")], id="only-empty-hops"),
    ],
)
def test_security_plugin_rate_limit_shares_one_bucket_without_a_usable_client_key(
    rate_limit_kwargs: dict[str, Any], templates: list[tuple[str, str]]
) -> None:
    """Requests with no trusted forwarded-for hop are all counted against a single bucket."""
    spec = _limited_route(RateLimitConfig(requests_per_window=2, window_seconds=60, **rate_limit_kwargs))
    requests = [
        Request.from_parts("GET", "/limited", b"", headers=[(name, value.format(n=n)) for name, value in templates])
        for n in range(3)
    ]
    assert [spec.invoker(request) for request in requests[:2]] == [{"status": "ok"}] * 2
    with pytest.raises(TooManyRequestsException):
        spec.invoker(requests[2])


def test_rate_limit_guard_capacity_and_refill_rate() -> None:
    """RateLimitGuard accepts positional or keyword capacity and refill_rate and delegates to native Rust."""
    guard = RateLimitGuard(2, 0.5)
    assert guard.capacity == 2
    assert guard.refill_rate == 0.5
    assert guard.max_keys == 65536
    assert not hasattr(guard, "_state")
    assert not hasattr(guard, "_lock")
    assert guard.remaining("client-1") == 2
    assert guard.reset_after("client-1") == 0.0
    assert guard.allow("client-1") is True
    assert guard.remaining("client-1") == 1
    assert guard.allow("client-1") is True
    assert guard.allow("client-1") is False
    assert guard.remaining("client-1") == 0
    wait_one = guard.reset_after("client-1")
    wait_two = guard.reset_after("client-1", tokens=2)
    assert 0.0 < wait_one <= 2.0
    assert wait_two > wait_one


def test_rate_limit_guard_refills_and_caps_at_capacity() -> None:
    """RateLimitGuard refills tokens over time in native Rust without exceeding capacity."""
    guard = RateLimitGuard(capacity=2, refill_rate=50.0)
    assert guard.allow("client-1") is True
    assert guard.allow("client-1") is True
    assert guard.allow("client-1") is False
    assert guard.remaining("client-1") == 0
    advance_rate_limiter_clock(guard._native, 0.06)
    assert guard.remaining("client-1") == 2
    assert guard.reset_after("client-1") == 0.0
    assert [guard.allow("client-1") for _ in range(3)] == [True, True, False]


def test_rate_limit_guard_fails_closed_at_max_keys_until_refill() -> None:
    """RateLimitGuard rejects new keys while max_keys buckets remain depleted and evicts refilled buckets."""
    guard = RateLimitGuard(capacity=1, refill_rate=0.0, max_keys=2)
    assert guard.max_keys == 2
    assert guard.allow("client-a") is True
    assert guard.remaining("client-a") == 0
    assert guard.reset_after("client-a") == float("inf")
    assert guard.allow("client-b") is True
    assert guard.remaining("client-b") == 0
    assert guard.allow("client-c") is False
    assert guard.remaining("client-a") == 0
    assert guard.allow("client-a") is False

    refilling = RateLimitGuard(capacity=1, refill_rate=100.0, max_keys=2)
    assert refilling.allow("client-a") is True
    assert refilling.allow("client-b") is True
    assert refilling.allow("client-c") is False
    advance_rate_limiter_clock(refilling._native, 0.03)
    assert refilling.allow("client-c") is True


def test_rate_limit_guard_rejects_non_positive_max_keys() -> None:
    """RateLimitGuard rejects max_keys values below one."""
    with pytest.raises(ValueError, match=r"RateLimitGuard\.max_keys must be at least 1"):
        RateLimitGuard(capacity=2, refill_rate=1.0, max_keys=0)


@contextmanager
def _shm_segment(prefix: str = "vtb-test-rl") -> "Generator[str]":
    segment = f"{prefix}-{uuid.uuid4().hex[:10]}"
    try:
        yield segment
    finally:
        handle = SharedCache(segment, capacity_bytes=65536, max_entries=16)
        handle.close()
        handle.unlink()


@pytest.mark.parametrize("backend_kind", ["memory", "shm"])
async def test_cache_rate_limit_store_shared_quotas_and_window_reset(backend_kind: str) -> None:
    """Two CacheRateLimitStore instances sharing a cache backend enforce combined quotas and reset on rollover."""
    now = 1000.0
    if backend_kind == "memory":
        shared_cache = AsyncCacheStore("memory://", _clock=lambda: now)
        store_a = CacheRateLimitStore(shared_cache, key_prefix="rl:test", clock=lambda: now)
        store_b = CacheRateLimitStore(shared_cache, key_prefix="rl:test", clock=lambda: now)
        try:
            d1 = await store_a.hit("client-1", limit=3, window_seconds=10.0)
            d2 = await store_b.hit("client-1", limit=3, window_seconds=10.0, cost=2)
            d3 = await store_a.hit("client-1", limit=3, window_seconds=10.0)
            d_other = await store_b.hit("client-2", limit=3, window_seconds=10.0)
            assert d1.allowed is True
            assert d2.allowed is True
            assert d3.allowed is False
            assert d3.retry_after is not None and d3.retry_after >= 1
            assert d_other.allowed is True

            now += 10.0
            d_reset = await store_b.hit("client-1", limit=3, window_seconds=10.0)
            assert d_reset.allowed is True
        finally:
            await store_a.aclose()
            await store_b.aclose()
            await shared_cache.aclose()
        return

    with _shm_segment() as segment:
        url = f"shm://{segment}"
        store_a = CacheRateLimitStore(url, key_prefix="rl:test", clock=lambda: now)
        store_b = CacheRateLimitStore(url, key_prefix="rl:test", clock=lambda: now)
        try:
            d1 = await store_a.hit("client-1", limit=3, window_seconds=10.0)
            d2 = await store_b.hit("client-1", limit=3, window_seconds=10.0, cost=2)
            d3 = await store_a.hit("client-1", limit=3, window_seconds=10.0)
            d_other = await store_b.hit("client-2", limit=3, window_seconds=10.0)
            assert d1.allowed is True
            assert d2.allowed is True
            assert d3.allowed is False
            assert d3.retry_after is not None and d3.retry_after >= 1
            assert d_other.allowed is True

            now += 10.0
            d_reset = await store_b.hit("client-1", limit=3, window_seconds=10.0)
            assert d_reset.allowed is True

            await store_a.aclose()
            still_active = await store_b.hit("client-3", limit=1, window_seconds=10.0)
            assert still_active.allowed is True
        finally:
            await store_a.aclose()
            await store_b.aclose()


async def test_cache_rate_limit_store_applies_ttl_to_new_and_immortal_buckets() -> None:
    """CacheRateLimitStore assigns TTLs on new buckets and repairs buckets missing TTL."""
    now = 500.0
    store = CacheRateLimitStore("memory://", key_prefix="rl:ttl", clock=lambda: now)
    try:
        assert (await store.hit("client-a", limit=2, window_seconds=5.0)).allowed is True
        slot = int(now // 5.0)
        bucket_a = _hashed_bucket_key("rl:ttl", slot, "client-a")
        ttl_a = await store.cache.remaining_ttl(bucket_a)
        assert ttl_a is not None and 0.0 < ttl_a <= 5.0

        bucket_b = _hashed_bucket_key("rl:ttl", slot, "client-b")
        await store.cache.incr(bucket_b, 1)
        assert await store.cache.remaining_ttl(bucket_b) is None
        assert (await store.hit("client-b", limit=2, window_seconds=5.0)).allowed is True
        ttl_b = await store.cache.remaining_ttl(bucket_b)
        assert ttl_b is not None and 0.0 < ttl_b <= 5.0
    finally:
        await store.aclose()


async def test_cache_rate_limit_store_shm_expires_over_real_time() -> None:
    """SHM-backed CacheRateLimitStore buckets expire in SharedCache after window_seconds."""
    now = 1000.0
    window_seconds = 0.5
    with _shm_segment() as segment:
        store = CacheRateLimitStore(f"shm://{segment}", key_prefix="rl:exp", clock=lambda: now)
        try:
            assert (await store.hit("client-exp", limit=1, window_seconds=window_seconds)).allowed is True
            assert (await store.hit("client-exp", limit=1, window_seconds=window_seconds)).allowed is False
            bucket_key = _hashed_bucket_key("rl:exp", int(now // window_seconds), "client-exp")
            async with asyncio.timeout(5.0):
                while await store.cache.has(bucket_key):
                    await asyncio.sleep(0.02)
            assert (await store.hit("client-exp", limit=1, window_seconds=window_seconds)).allowed is True
        finally:
            await store.aclose()


@pytest.mark.parametrize("backend_kind", ["memory", "shm"])
async def test_security_plugin_store_url_enforces_shared_quotas_and_cleans_up(backend_kind: str) -> None:
    """SecurityPlugin wires store_url into DI/state, shares SHM quotas across workers, and closes cleanly on shutdown."""
    if backend_kind == "memory":
        rl_cfg = RateLimitConfig(
            requests_per_window=2,
            window_seconds=60.0,
            store_url="memory://",
            store_key_prefix="sec:rl",
        )
        plugin = SecurityPlugin(SecurityConfig(rate_limit=rl_cfg, exclude_paths=()))
        app = Vertebra(plugins=[plugin])
        spec = status_route(app, "GET", "/limited")
        store = app.state["rate_limit_store"]
        assert isinstance(store, CacheRateLimitStore)
        assert isinstance(store, RateLimitStore)
        assert RateLimitStore in app.dependencies

        req = Request.from_parts("GET", "/limited", b"", headers=[("x-forwarded-for", "203.0.113.7")])
        assert await spec.invoker(req) == {"status": "ok"}
        assert await spec.invoker(req) == {"status": "ok"}
        with pytest.raises(TooManyRequestsException) as exc_info:
            await spec.invoker(req)
        assert exc_info.value.status_code == 429
        assert "Retry-After" in (exc_info.value.headers or {})

        await app.shutdown()
        assert store._closed is True
        return

    with _shm_segment() as segment:
        url = f"shm://{segment}"
        rl_cfg_a = RateLimitConfig(
            requests_per_window=2,
            window_seconds=60.0,
            store_url=url,
            store_key_prefix="sec:rl",
        )
        rl_cfg_b = RateLimitConfig(
            requests_per_window=2,
            window_seconds=60.0,
            store_url=url,
            store_key_prefix="sec:rl",
        )
        app_a = Vertebra(plugins=[SecurityPlugin(SecurityConfig(rate_limit=rl_cfg_a, exclude_paths=()))])
        app_b = Vertebra(plugins=[SecurityPlugin(SecurityConfig(rate_limit=rl_cfg_b, exclude_paths=()))])
        spec_a = status_route(app_a, "GET", "/limited")
        spec_b = status_route(app_b, "GET", "/limited")

        req_shared = Request.from_parts("GET", "/limited", b"", headers=[("x-forwarded-for", "203.0.113.7")])
        req_other = Request.from_parts("GET", "/limited", b"", headers=[("x-forwarded-for", "203.0.113.99")])
        try:
            assert await spec_a.invoker(req_shared) == {"status": "ok"}
            assert await spec_b.invoker(req_shared) == {"status": "ok"}
            with pytest.raises(TooManyRequestsException) as exc_info:
                await spec_a.invoker(req_shared)
            assert exc_info.value.status_code == 429

            await app_a.shutdown()
            with pytest.raises(TooManyRequestsException):
                await spec_b.invoker(req_shared)
            assert await spec_b.invoker(req_other) == {"status": "ok"}
        finally:
            await app_a.shutdown()
            await app_b.shutdown()


def test_resolve_rate_limit_store_and_validation() -> None:
    """resolve_rate_limit_store distinguishes explicit stores, URL-backed stores, and local guards."""
    explicit = MemoryRateLimitStore()
    assert resolve_rate_limit_store(RateLimitConfig()) == (None, False)
    assert resolve_rate_limit_store(RateLimitConfig(store=explicit)) == (explicit, False)

    resolved, owns = resolve_rate_limit_store(RateLimitConfig(store_url="memory://", store_key_prefix="custom:rl"))
    assert owns is True
    assert isinstance(resolved, CacheRateLimitStore)
    assert resolved.key_prefix == "custom:rl"

    for bad_prefix in ("", "   ", ":::"):
        with pytest.raises(ImproperConfigurationError):
            CacheRateLimitStore("memory://", key_prefix=bad_prefix)
    for bad_url in ("", "   ", "\t\n"):
        with pytest.raises(ImproperConfigurationError):
            CacheRateLimitStore(bad_url)
    with pytest.raises(ValueError, match="Unsupported cache URL scheme"):
        CacheRateLimitStore("bad://default")


async def test_cache_rate_limit_store_avoids_repeated_remaining_ttl_lookups(monkeypatch: pytest.MonkeyPatch) -> None:
    """Subsequent hits in the same window avoid repeated remaining_ttl cache round trips."""
    now = 900.0
    store = CacheRateLimitStore("memory://", key_prefix="rl:once", clock=lambda: now)
    remaining_calls: list[str] = []
    real_remaining_ttl = AsyncCacheStore.remaining_ttl

    async def _counting_remaining_ttl(self_cache: AsyncCacheStore, key: str) -> float | None:
        if self_cache is store.cache:
            remaining_calls.append(key)
        return await real_remaining_ttl(self_cache, key)

    monkeypatch.setattr(AsyncCacheStore, "remaining_ttl", _counting_remaining_ttl)
    try:
        for _ in range(5):
            assert (await store.hit("client-1", limit=10, window_seconds=5.0)).allowed is True
        assert remaining_calls == []

        slot = int(now // 5.0)
        preseeded = _hashed_bucket_key("rl:once", slot, "client-2")
        await store.cache.incr(preseeded, 1)
        for _ in range(5):
            assert (await store.hit("client-2", limit=10, window_seconds=5.0)).allowed is True
        assert remaining_calls == [preseeded]
    finally:
        await store.aclose()


@pytest.mark.parametrize("is_async", [False, True])
async def test_sqlspec_rate_limit_store_preformats_sql_and_uses_select_value(
    is_async: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SQLSpecRateLimitStore caches DDL/upsert/purge SQL in __init__ and uses select_value on hit."""
    now = [1000.0]
    cfg: Any = (
        SQLiteAsyncConfig(connection_config={"database": ":memory:"})
        if is_async
        else SQLiteSyncConfig(connection_config={"database": ":memory:"})
    )
    store = SQLSpecRateLimitStore(cfg, table_name="rl_buckets", clock=lambda: now[0])
    assert store.ddl() is store.ddl()
    assert "rl_buckets" in store._upsert_sql_cached
    assert "rl_buckets" in store._purge_sql_cached
    await store.create_table()

    select_value_calls = 0
    select_one_calls = 0
    seen_upsert_sql: list[Any] = []
    driver_cls = cfg.driver_type
    real_select_value = driver_cls.select_value
    real_select_one = driver_cls.select_one

    if is_async:

        async def _counting_select_value_async(self: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal select_value_calls
            select_value_calls += 1
            seen_upsert_sql.append(args[0])
            return await real_select_value(self, *args, **kwargs)

        async def _counting_select_one_async(self: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal select_one_calls
            select_one_calls += 1
            return await real_select_one(self, *args, **kwargs)

        monkeypatch.setattr(driver_cls, "select_value", _counting_select_value_async)
        monkeypatch.setattr(driver_cls, "select_one", _counting_select_one_async)
    else:

        def _counting_select_value_sync(self: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal select_value_calls
            select_value_calls += 1
            seen_upsert_sql.append(args[0])
            return real_select_value(self, *args, **kwargs)

        def _counting_select_one_sync(self: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal select_one_calls
            select_one_calls += 1
            return real_select_one(self, *args, **kwargs)

        monkeypatch.setattr(driver_cls, "select_value", _counting_select_value_sync)
        monkeypatch.setattr(driver_cls, "select_one", _counting_select_one_sync)

    try:
        d1 = await store.hit("client-a", limit=2, window_seconds=10.0)
        d2 = await store.hit("client-a", limit=2, window_seconds=10.0)
        d3 = await store.hit("client-a", limit=2, window_seconds=10.0)
        assert d1.allowed is True
        assert d2.allowed is True
        assert d3.allowed is False
        assert d3.retry_after is not None and d3.retry_after >= 1
        assert select_value_calls == 3
        assert select_one_calls == 0
        assert all(sql is store._upsert_sql_cached for sql in seen_upsert_sql)

        now[0] += 15.0
        purged = await store.purge_expired()
        assert purged == 1
        d4 = await store.hit("client-a", limit=2, window_seconds=10.0)
        assert d4.allowed is True
        assert select_value_calls == 4
    finally:
        if is_async:
            await cfg.close_pool()
        else:
            cfg.close_pool()


async def test_kv_rate_limit_store_runs_disjoint_keys_concurrently_and_is_multiloop_safe() -> None:
    """KVRateLimitStore overlaps disjoint keys in flight, serializes same-key hits, and works across loops."""

    class _BarrierKVStore:
        def __init__(self) -> None:
            self._inner = MemoryStore()
            self._entered = 0
            self._both_in_flight = asyncio.Event()
            self.gate_enabled = True

        async def get(self, key: str, renew_for: Any = None) -> bytes | None:
            if self.gate_enabled:
                self._entered += 1
                if self._entered >= 2:
                    self._both_in_flight.set()
                await asyncio.wait_for(self._both_in_flight.wait(), timeout=2.0)
            return await self._inner.get(key, renew_for=renew_for)

        async def set(self, key: str, value: str | bytes, expires_in: Any = None) -> None:
            await self._inner.set(key, value, expires_in=expires_in)

        async def delete(self, key: str) -> None:
            await self._inner.delete(key)

        async def delete_all(self) -> None:
            await self._inner.delete_all()

        async def exists(self, key: str) -> bool:
            return await self._inner.exists(key)

        async def expires_in(self, key: str) -> int | None:
            return await self._inner.expires_in(key)

    backend = _BarrierKVStore()
    store = KVRateLimitStore(backend, clock=lambda: 1000.0)
    d1, d2 = await asyncio.gather(
        store.hit("k1", limit=2, window_seconds=60.0),
        store.hit("k2", limit=2, window_seconds=60.0),
    )
    assert d1.allowed is True
    assert d2.allowed is True

    backend.gate_enabled = False
    same_key_decisions = await asyncio.gather(
        store.hit("same", limit=2, window_seconds=60.0),
        store.hit("same", limit=2, window_seconds=60.0),
        store.hit("same", limit=2, window_seconds=60.0),
    )
    assert sum(1 for item in same_key_decisions if item.allowed) == 2
    assert sum(1 for item in same_key_decisions if not item.allowed) == 1

    multiloop_store = KVRateLimitStore(MemoryStore(), clock=lambda: 1000.0)
    r1 = await asyncio.to_thread(asyncio.run, multiloop_store.hit("ml", limit=2, window_seconds=60.0))
    r2 = await asyncio.to_thread(asyncio.run, multiloop_store.hit("ml", limit=2, window_seconds=60.0))
    r3 = await asyncio.to_thread(asyncio.run, multiloop_store.hit("ml", limit=2, window_seconds=60.0))
    assert (r1.allowed, r2.allowed, r3.allowed) == (True, True, False)


async def test_memory_rate_limit_store_bounded_heap_pruning_and_capacity_eviction() -> None:
    """MemoryRateLimitStore prunes via heap heads, evicts earliest-expiring live key at capacity, and purges exact counts."""
    now = [1000.0]
    store = MemoryRateLimitStore(max_keys=5050, clock=lambda: now[0])
    for idx in range(5000):
        assert (await store.hit(f"live-{idx}", limit=5, window_seconds=600.0)).allowed is True
    for idx in range(10):
        assert (await store.hit(f"short-{idx}", limit=5, window_seconds=10.0)).allowed is True

    now[0] = 1015.0
    assert await store.purge_expired() == 10
    assert len(store._buckets) == 5000

    bounded = MemoryRateLimitStore(max_keys=2, clock=lambda: now[0])
    await bounded.hit("earliest", limit=1, window_seconds=10.0)
    await bounded.hit("later", limit=1, window_seconds=100.0)
    await bounded.hit("newest", limit=1, window_seconds=100.0)
    assert "earliest" not in bounded._buckets
    assert set(bounded._buckets) == {"later", "newest"}
