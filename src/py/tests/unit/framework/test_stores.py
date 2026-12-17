"""Unit tests for KeyValueStore, BaseKeyValueStore L1 cache, MemoryStore, and StoresPlugin."""

import asyncio
import gc
import json
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest

from vertebra.db.adapters.redis import AsyncRedisDriver, RedisConfig
from vertebra.db.adapters.valkey import AsyncValkeyDriver
from vertebra.extensions.sqlspec.adapters.sqlite import SQLiteAsyncConfig, SQLiteSyncConfig
from vertebra.extensions.sqlspec.store import SQLSpecStore
from vertebra.framework.app import Vertebra
from vertebra.framework.routing.response_cache import (
    CACHE_FOREVER,
    ResponseCacheConfig,
    _CachedResponseEnvelope,
    decode_cached_response,
    default_cache_key_builder,
    default_cache_response_filter,
    encode_cached_response,
)
from vertebra.framework.storage import MemoryConfig, StoragePlugin
from vertebra.framework.stores import (
    AtomicKeyValueStoreProtocol,
    BaseKeyValueStore,
    KeyValueStore,
    MemoryStore,
    NamespacedStore,
    RedisStore,
    StoresPlugin,
    ValkeyStore,
    acquire_shared_stores,
    release_shared_stores,
)
from vertebra.server.offload import OffloadPlan, StaticMountOffloadSpec
from vertebra.testing import AsyncTestClient, SyncTestClient
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_msgpack

if TYPE_CHECKING:
    from tests.unit.conftest import Resp3FakeServer


@pytest.mark.anyio
async def test_key_value_store_redis_invalidation_read_through_and_ttl_renewal(
    resp3_server: "Resp3FakeServer",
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
        assert len(store._entries) <= 4
    assert list(store._entries.keys()) == ["vertebra:k3", "vertebra:k0", "vertebra:k4", "vertebra:k5"]

    for idx in range(6, 9):
        await store.set(f"k{idx}", f"v{idx}".encode())
        assert len(store._entries) == 4
    assert await store.get("k6") == b"v6"
    await store.set("k9", b"v9")
    assert len(store._entries) == 4
    assert "vertebra:k6" in store._entries
    assert list(store._entries.keys()) == ["vertebra:k7", "vertebra:k8", "vertebra:k6", "vertebra:k9"]

    disabled = BaseKeyValueStore(max_l1_entries=0)
    await disabled.set("ephemeral", b"123")
    assert len(disabled._entries) == 0
    assert await disabled.get("ephemeral") is None
    assert len(disabled._entries) == 0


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
        finally:
            loop.close()

    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = [executor.submit(worker, i) for i in range(4)]
        for fut in futures:
            fut.result()
    assert len(store._entries) <= 64


def test_vertebra_app_import_defers_optional_stores_and_server_mounts() -> None:
    """Importing Vertebra and get does not eagerly import Litestar, Redis/Valkey adapters, or server mounts."""
    forbidden = (
        "litestar",
        "vertebra.db.adapters.redis",
        "vertebra.db.adapters.valkey",
        "vertebra.server.mounts.spec",
        "vertebra.server.offload",
        "vertebra.server.discovery",
        "vertebra.framework._welcome",
    )
    script = (
        "import json, sys\n"
        "from vertebra import Vertebra, get\n"
        "app = Vertebra()\n"
        f"forbidden = {list(forbidden)!r}\n"
        "loaded = [name for name in forbidden if name in sys.modules]\n"
        "print(json.dumps({'loaded': loaded, 'has_app': isinstance(app, Vertebra), 'callable_get': callable(get)}))\n"
    )
    completed = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=True,
    )
    payload = json.loads(completed.stdout)
    assert payload == {"loaded": [], "has_app": True, "callable_get": True}


@pytest.mark.parametrize(
    "first_trigger",
    ["base", "namespaced"],
    ids=["base-store-first", "namespaced-store-first"],
)
def test_stores_register_with_litestar_store_abc_lazily_after_import(first_trigger: str) -> None:
    """Store classes stay unregistered until Litestar loads, then all 6 register on first instantiation."""
    script = f"""
import json, sys, time
t0 = time.perf_counter()
from vertebra import Vertebra, get
import_ms = (time.perf_counter() - t0) * 1000.0
from vertebra.framework.stores import (
    BaseKeyValueStore,
    KeyValueStore,
    MemoryStore,
    NamespacedStore,
    RedisStore,
    ValkeyStore,
)
litestar_before = "litestar" in sys.modules
from litestar.stores.base import Store

class _MinimalStore:
    async def get(self, key: str, renew_for=None):
        return None
    async def set(self, key: str, value, expires_in=None):
        return None
    async def delete(self, key: str):
        return None
    async def delete_all(self):
        return None
    async def exists(self, key: str):
        return False
    async def expires_in(self, key: str):
        return None

if {first_trigger!r} == "base":
    instance = MemoryStore()
else:
    instance = NamespacedStore(_MinimalStore(), "ns")

classes = [BaseKeyValueStore, MemoryStore, ValkeyStore, RedisStore, KeyValueStore, NamespacedStore]
print(json.dumps({{
    "import_ms": import_ms,
    "litestar_before": litestar_before,
    "instance_is_store": isinstance(instance, Store),
    "subclasses": {{cls.__name__: issubclass(cls, Store) for cls in classes}},
}}))
"""
    completed = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=True,
    )
    payload = json.loads(completed.stdout)
    assert payload["litestar_before"] is False
    assert payload["import_ms"] < 1500.0
    assert payload["instance_is_store"] is True
    assert payload["subclasses"] == {
        "BaseKeyValueStore": True,
        "MemoryStore": True,
        "ValkeyStore": True,
        "RedisStore": True,
        "KeyValueStore": True,
        "NamespacedStore": True,
    }


@pytest.mark.parametrize(
    ("store_cls", "factory_name", "url", "expected_driver_cls"),
    [
        (RedisStore, "from_redis", "redis://127.0.0.1:6379/0", AsyncRedisDriver),
        (ValkeyStore, "from_valkey", "valkey://127.0.0.1:6379/0", AsyncValkeyDriver),
    ],
    ids=["redis", "valkey"],
)
def test_store_from_url_and_direct_driver_lazy_adapter_loading(
    monkeypatch: pytest.MonkeyPatch,
    store_cls: type[RedisStore] | type[ValkeyStore],
    factory_name: str,
    url: str,
    expected_driver_cls: type[AsyncRedisDriver] | type[AsyncValkeyDriver],
) -> None:
    """Direct driver injection skips ensure_module while from_url and BaseKeyValueStore factories resolve lazily."""
    from_url_store = store_cls.from_url(url, key_prefix="lazy-url")
    assert isinstance(from_url_store.driver, expected_driver_cls)
    assert from_url_store.key_prefix == "lazy-url"

    factory = getattr(BaseKeyValueStore, factory_name)
    from_base_store = factory(url, key_prefix="lazy-base")
    assert isinstance(from_base_store.driver, expected_driver_cls)
    assert from_base_store.key_prefix == "lazy-base"

    def _forbid_ensure_module(module_name: str, **_kwargs: Any) -> Any:
        msg = f"Unexpected lazy module load for {module_name}"
        raise AssertionError(msg)

    monkeypatch.setattr("vertebra.framework.stores.ensure_module", _forbid_ensure_module)
    injected_driver: Any = _RecordingDriver()
    direct_store = store_cls(driver=injected_driver, client_tracking=False)
    assert direct_store.driver is injected_driver


def test_vertebra_mount_and_build_offload_plan_with_deferred_server_modules() -> None:
    """Vertebra.mount and build_offload_plan resolve server modules lazily without changing behavior."""
    bare_app = Vertebra()
    assert bare_app.build_offload_plan() is None

    bare_app.mount("/sub", "vertebra.framework.app:Vertebra", lazy=True)
    assert bare_app.mounts == (("/sub", "vertebra.framework.app:Vertebra", "auto"),)

    with pytest.raises(ValueError, match="module:attr"):
        bare_app.mount("/bad", "invalid-target-without-colon", lazy=True)

    static_spec = StaticMountOffloadSpec(
        path_prefix="/assets",
        directories=("/tmp",),
        html_mode=False,
        send_as_attachment=False,
        headers={},
    )
    static_app = Vertebra(static_mounts=(static_spec,))
    plan = static_app.build_offload_plan()
    assert isinstance(plan, OffloadPlan)
    assert plan.static_mounts == (static_spec,)


class _AtomicCommandDriver:
    """Fake RESP driver supporting atomic SET ... NX via execute_command."""

    def __init__(self) -> None:
        self.values: dict[str, bytes] = {}
        self.commands: list[tuple[Any, ...]] = []

    async def execute_command(self, *parts: Any) -> str | None:
        self.commands.append(parts)
        if parts[0] == "SET" and "NX" in parts:
            key = str(parts[1])
            value = bytes(parts[2])
            if key in self.values:
                return None
            self.values[key] = value
            return "OK"
        return "OK"

    async def close(self) -> None:
        return None


class _MinimalNonAtomicStore:
    """Minimal KeyValueStoreProtocol implementation omitting set_if_absent."""

    async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        _ = (key, renew_for)
        return None

    async def set(self, key: str, value: str | bytes, expires_in: int | timedelta | None = None) -> None:
        _ = (key, value, expires_in)

    async def delete(self, key: str) -> None:
        _ = key

    async def delete_all(self) -> None:
        return None

    async def exists(self, key: str) -> bool:
        _ = key
        return False

    async def expires_in(self, key: str) -> int | None:
        _ = key
        return None


@pytest.mark.anyio
async def test_set_if_absent_memory_namespaced_and_driver_stores() -> None:
    """BaseKeyValueStore, MemoryStore, and NamespacedStore enforce atomic set_if_absent with TTL and L1 rules."""
    mem = MemoryStore()
    assert isinstance(mem, AtomicKeyValueStoreProtocol)

    assert await mem.set_if_absent("claim", b"first", expires_in=timedelta(milliseconds=40)) is True
    assert await mem.set_if_absent("claim", b"second", expires_in=timedelta(seconds=5)) is False
    assert await mem.get("claim") == b"first"

    await anyio.sleep(0.06)
    assert await mem.set_if_absent("claim", b"third", expires_in=timedelta(seconds=5)) is True
    assert await mem.get("claim") == b"third"

    results: list[bool] = []
    ready = 0
    gate = anyio.Event()

    async def _contend(payload: bytes) -> None:
        nonlocal ready
        ready += 1
        if ready == 2:
            gate.set()
        await gate.wait()
        results.append(await mem.set_if_absent("race-key", payload, expires_in=10))

    async with anyio.create_task_group() as tg:
        tg.start_soon(_contend, b"a")
        tg.start_soon(_contend, b"b")
    assert sorted(results) == [False, True]

    namespaced = mem.namespace("ns")
    assert isinstance(namespaced, AtomicKeyValueStoreProtocol)
    assert namespaced.store is mem
    assert await namespaced.set_if_absent("item", b"v1", expires_in=10) is True
    assert await namespaced.set_if_absent("item", b"v2", expires_in=10) is False
    assert await namespaced.get("item") == b"v1"

    non_atomic_ns = NamespacedStore(_MinimalNonAtomicStore(), "ns")
    with pytest.raises(NotImplementedError, match="set_if_absent"):
        await non_atomic_ns.set_if_absent("item", b"v1")

    driver = _AtomicCommandDriver()
    driver_store = BaseKeyValueStore(driver=cast("Any", driver), key_prefix="p", client_tracking=False)
    assert await driver_store.set_if_absent("k", b"v1", expires_in=2) is True
    assert driver_store._entries["p:k"][0] == b"v1"
    assert await driver_store.set_if_absent("k", b"v2", expires_in=2) is False
    assert driver_store._entries["p:k"][0] == b"v1"
    assert driver.commands == [
        ("SET", "p:k", b"v1", "PX", 2000, "NX"),
        ("SET", "p:k", b"v2", "PX", 2000, "NX"),
    ]


@pytest.mark.anyio
@pytest.mark.parametrize(
    "config_factory",
    [
        pytest.param(lambda: SQLiteSyncConfig(path=":memory:", share_pool=False), id="sqlite-sync"),
        pytest.param(lambda: SQLiteAsyncConfig(path=":memory:", share_pool=False), id="sqlite-async"),
    ],
)
async def test_sqlspec_store_set_if_absent_atomic_and_expiry(config_factory: Any) -> None:
    """SQLSpecStore implements AtomicKeyValueStoreProtocol and replaces only absent or expired keys."""
    async with SQLSpecStore(config_factory(), table_name="atomic_kv") as store:
        assert isinstance(store, AtomicKeyValueStoreProtocol)
        await store.create_table()

        assert await store.set_if_absent("k1", b"v1", expires_in=timedelta(milliseconds=40)) is True
        assert await store.set_if_absent("k1", b"v2", expires_in=timedelta(seconds=30)) is False
        assert await store.get("k1") == b"v1"

        await anyio.sleep(0.06)
        assert await store.set_if_absent("k1", b"v3", expires_in=timedelta(seconds=30)) is True
        assert await store.get("k1") == b"v3"

        assert await store.set_if_absent("perm", b"p1") is True
        assert await store.set_if_absent("perm", b"p2") is False
        assert await store.get("perm") == b"p1"


@pytest.mark.parametrize(
    "construct_plugin_before_litestar",
    [False, True],
    ids=["plugin-after-litestar", "plugin-before-litestar"],
)
def test_store_constructed_before_litestar_import_registers_on_litestar_plugin_init(
    construct_plugin_before_litestar: bool,
) -> None:
    """A store instantiated before importing litestar is recognized as a Litestar Store once VertebraPlugin initializes."""
    script = f"""
import json, sys
from vertebra.framework.stores import (
    BaseKeyValueStore,
    KeyValueStore,
    MemoryStore,
    NamespacedStore,
    RedisStore,
    ValkeyStore,
)
pre_existing_store = MemoryStore()
litestar_before_store = "litestar" in sys.modules
if {construct_plugin_before_litestar!r}:
    from vertebra.extensions.litestar import VertebraPlugin
    plugin = VertebraPlugin()
    litestar_before_app = "litestar" in sys.modules
    from litestar import Litestar
    from litestar.stores.base import Store
    app = Litestar(plugins=[plugin])
else:
    litestar_before_app = "litestar" in sys.modules
    from litestar import Litestar
    from litestar.stores.base import Store
    from vertebra.extensions.litestar import VertebraPlugin
    plugin = VertebraPlugin()
    app = Litestar(stores={{"pre": pre_existing_store}}, plugins=[plugin])

classes = [BaseKeyValueStore, MemoryStore, ValkeyStore, RedisStore, KeyValueStore, NamespacedStore]
print(json.dumps({{
    "litestar_before_store": litestar_before_store,
    "litestar_before_app": litestar_before_app,
    "pre_existing_is_store": isinstance(pre_existing_store, Store),
    "subclasses": {{cls.__name__: issubclass(cls, Store) for cls in classes}},
}}))
"""
    completed = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=True,
    )
    payload = json.loads(completed.stdout)
    assert payload["litestar_before_store"] is False
    assert payload["litestar_before_app"] is False
    assert payload["pre_existing_is_store"] is True
    assert payload["subclasses"] == {
        "BaseKeyValueStore": True,
        "MemoryStore": True,
        "ValkeyStore": True,
        "RedisStore": True,
        "KeyValueStore": True,
        "NamespacedStore": True,
    }


def _make_cache_request(
    method: str,
    target: str,
    *,
    headers: list[tuple[str, str]] | None = None,
    tls: bool = False,
) -> Any:
    """Construct a native Request for cache key builder tests."""
    from vertebra._vertebra import Request

    return Request.from_parts(method, target, headers=headers, tls=tls)


@pytest.mark.parametrize(
    ("lhs_args", "rhs_args"),
    [
        (
            ("GET", "/items", [("Host", "a.example")], False),
            ("GET", "/items", [("Host", "b.example")], False),
        ),
        (
            ("GET", "/items", [("Host", "a.example")], False),
            ("GET", "/items", [("Host", "a.example")], True),
        ),
        (
            ("GET", "/a/b?c=1", None, False),
            ("GET", "/a?b=c=1", None, False),
        ),
        (
            ("GET", "/items?a=1", None, False),
            ("GET", "/items?a=1&a=2", None, False),
        ),
        (
            ("GET", "/items", None, False),
            ("HEAD", "/items", None, False),
        ),
    ],
    ids=[
        "distinct-host",
        "distinct-scheme",
        "swapped-path-query-delimiters",
        "repeated-query-key-count",
        "distinct-method",
    ],
)
def test_default_cache_key_builder_prevents_collisions(
    lhs_args: tuple[str, str, list[tuple[str, str]] | None, bool],
    rhs_args: tuple[str, str, list[tuple[str, str]] | None, bool],
) -> None:
    """default_cache_key_builder emits distinct v2 keys across hosts, schemes, methods, and delimiter boundaries."""
    lhs = _make_cache_request(lhs_args[0], lhs_args[1], headers=lhs_args[2], tls=lhs_args[3])
    rhs = _make_cache_request(rhs_args[0], rhs_args[1], headers=rhs_args[2], tls=rhs_args[3])

    lhs_key = default_cache_key_builder(lhs)
    rhs_key = default_cache_key_builder(rhs)

    assert lhs_key.startswith("v2:")
    assert rhs_key.startswith("v2:")
    assert lhs_key != rhs_key


@pytest.mark.parametrize(
    ("lhs_args", "rhs_args"),
    [
        (
            ("GET", "/items?b=2&a=1", None, False),
            ("GET", "/items?a=1&b=2", None, False),
        ),
        (
            ("GET", "/items?a=2&a=1", None, False),
            ("GET", "/items?a=1&a=2", None, False),
        ),
        (
            ("GET", "/items?flag=", None, False),
            ("GET", "/items?flag", None, False),
        ),
        (
            ("get", "/items", [("Host", "A.Example")], False),
            ("GET", "/items", [("Host", "a.example")], False),
        ),
    ],
    ids=[
        "reordered-query-params",
        "reordered-repeated-keys",
        "blank-query-value",
        "case-normalized-method-and-host",
    ],
)
def test_default_cache_key_builder_canonicalizes_equivalent_requests(
    lhs_args: tuple[str, str, list[tuple[str, str]] | None, bool],
    rhs_args: tuple[str, str, list[tuple[str, str]] | None, bool],
) -> None:
    """default_cache_key_builder canonicalizes query order, method casing, and Host casing."""
    lhs = _make_cache_request(lhs_args[0], lhs_args[1], headers=lhs_args[2], tls=lhs_args[3])
    rhs = _make_cache_request(rhs_args[0], rhs_args[1], headers=rhs_args[2], tls=rhs_args[3])

    assert default_cache_key_builder(lhs) == default_cache_key_builder(rhs)


def test_response_cache_config_validation_and_defaults() -> None:
    """ResponseCacheConfig provides safe defaults and rejects negative or boolean expirations."""
    cfg = ResponseCacheConfig()
    assert cfg.default_expiration == 60
    assert cfg.store == "response_cache"
    assert cfg.key_builder is default_cache_key_builder
    assert cfg.cache_response_filter is default_cache_response_filter
    assert default_cache_response_filter(200) is True
    assert default_cache_response_filter(304) is True
    assert default_cache_response_filter(400) is False
    assert CACHE_FOREVER == "forever"

    with pytest.raises(ImproperConfigurationError, match=">= 0"):
        ResponseCacheConfig(default_expiration=-1)
    with pytest.raises(ImproperConfigurationError, match="int"):
        ResponseCacheConfig(default_expiration=True)
    with pytest.raises(ImproperConfigurationError, match="non-empty"):
        ResponseCacheConfig(store=" ")


@pytest.mark.anyio
async def test_cached_response_envelope_msgpack_roundtrip_in_memory_store() -> None:
    """_CachedResponseEnvelope encodes compactly through serializers and roundtrips via MemoryStore."""
    store = MemoryStore()
    payload = encode_cached_response(
        200,
        (("content-type", "application/json"), ("x-cache", "miss")),
        b'{"ok":true}',
    )
    await store.set("v2:key", payload, expires_in=30)
    raw = await store.get("v2:key")
    assert raw is not None

    decoded = decode_cached_response(raw)
    assert isinstance(decoded, _CachedResponseEnvelope)
    assert decoded.status == 200
    assert decoded.headers == (("content-type", "application/json"), ("x-cache", "miss"))
    assert decoded.body == b'{"ok":true}'


class _AsyncRecordingStore:
    """In-process KeyValueStoreProtocol test double exercising the async cache wrapper path."""

    def __init__(self) -> None:
        self.entries: dict[str, tuple[bytes, int | timedelta | None]] = {}
        self.gets: list[str] = []
        self.sets: list[tuple[str, int | timedelta | None]] = []
        self.deletes: list[str] = []

    async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        del renew_for
        self.gets.append(key)
        entry = self.entries.get(key)
        return entry[0] if entry is not None else None

    async def set(
        self,
        key: str,
        value: str | bytes,
        expires_in: int | timedelta | None = None,
    ) -> None:
        payload = value.encode("utf-8") if isinstance(value, str) else bytes(value)
        self.entries[key] = (payload, expires_in)
        self.sets.append((key, expires_in))

    async def delete(self, key: str) -> None:
        self.deletes.append(key)
        self.entries.pop(key, None)

    async def delete_all(self) -> None:
        self.entries.clear()

    async def exists(self, key: str) -> bool:
        return key in self.entries

    async def expires_in(self, key: str) -> int | None:
        entry = self.entries.get(key)
        if entry is None or entry[1] is None:
            return None
        ttl = entry[1]
        return int(ttl.total_seconds()) if isinstance(ttl, timedelta) else ttl


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "sync-thread", "async"])
async def test_response_cache_async_store_protocol_with_sync_threaded_and_async_routes(mode: str) -> None:
    """Custom KeyValueStoreProtocol stores route through the async cache wrapper for all handler kinds."""
    custom_store = _AsyncRecordingStore()
    calls = 0

    def sync_handler() -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return {"mode": mode, "calls": calls}

    async def async_handler() -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return {"mode": mode, "calls": calls}

    app = Vertebra(
        response_cache_config=ResponseCacheConfig(
            store="edge_cache",
            default_expiration=45,
            cache_response_filter=lambda status: status == 200,
        ),
        stores={"edge_cache": custom_store},
    )
    if mode == "async":
        app.get("/edge", cache=True)(async_handler)
    else:
        app.get("/edge", cache=True, sync_to_thread=(mode == "sync-thread"))(sync_handler)

    @app.get("/filtered", status_code=202, cache=True)
    def filtered_route() -> dict[str, int]:
        nonlocal calls
        calls += 1
        return {"filtered": calls}

    async with AsyncTestClient(app) as client:
        r1 = await client.get("/edge")
        r2 = await client.get("/edge")
        f1 = await client.get("/filtered")
        f2 = await client.get("/filtered")

    assert r1.json() == {"mode": mode, "calls": 1}
    assert r2.json() == {"mode": mode, "calls": 1}
    assert f1.status_code == 202 and f1.json() == {"filtered": 2}
    assert f2.status_code == 202 and f2.json() == {"filtered": 3}
    assert calls == 3
    assert len(custom_store.sets) == 1
    stored_key, stored_ttl = custom_store.sets[0]
    assert stored_key.startswith("v2:")
    assert stored_ttl == 45

    custom_store.entries[stored_key] = (b"\xff\x00corrupt", 45)
    async with AsyncTestClient(app) as client:
        repaired = await client.get("/edge")
        rehit = await client.get("/edge")
    assert repaired.json() == {"mode": mode, "calls": 4}
    assert rehit.json() == {"mode": mode, "calls": 4}
    assert stored_key in custom_store.deletes


@pytest.mark.parametrize("sync_to_thread", [False, True], ids=["sync-inline", "sync-thread"])
def test_response_cache_async_store_protocol_via_sync_test_client(sync_to_thread: bool) -> None:
    """SyncTestClient executes sync routes backed by an async KeyValueStoreProtocol store."""
    custom_store = _AsyncRecordingStore()
    calls = 0
    app = Vertebra(
        response_cache_config=ResponseCacheConfig(store="edge_cache", default_expiration=45),
        stores={"edge_cache": custom_store},
    )

    @app.get("/edge", cache=True, sync_to_thread=sync_to_thread)
    def sync_handler() -> dict[str, int]:
        nonlocal calls
        calls += 1
        return {"calls": calls}

    with SyncTestClient(app) as client:
        r1 = client.get("/edge")
        r2 = client.get("/edge")

    assert r1.json() == {"calls": 1}
    assert r2.json() == {"calls": 1}
    assert calls == 1
    assert len(custom_store.sets) == 1


@pytest.mark.anyio
async def test_response_cache_preserves_media_type_status_and_empty_204() -> None:
    """Cached responses preserve route content-type, custom status codes, msgpack bodies, and 204 empty payloads."""
    calls = {"text": 0, "msgpack": 0, "empty": 0}
    app = Vertebra()

    @app.get("/text", status_code=201, cache=True)
    def text_route() -> str:
        calls["text"] += 1
        return f"hello-{calls['text']}"

    @app.get("/msgpack", media_type="application/x-msgpack", cache=True)
    def msgpack_route() -> dict[str, int]:
        calls["msgpack"] += 1
        return {"seq": calls["msgpack"]}

    @app.get("/empty", status_code=204, cache=True)
    def empty_route() -> None:
        calls["empty"] += 1

    async with AsyncTestClient(app) as client:
        t1 = await client.get("/text")
        t2 = await client.get("/text")
        m1 = await client.get("/msgpack")
        m2 = await client.get("/msgpack")
        e1 = await client.get("/empty")
        e2 = await client.get("/empty")

    assert (t1.status_code, t2.status_code) == (201, 201)
    assert t1.headers["content-type"] == "text/plain; charset=utf-8"
    assert t2.headers["content-type"] == "text/plain; charset=utf-8"
    assert (t1.text, t2.text) == ("hello-1", "hello-1")

    assert (m1.status_code, m2.status_code) == (200, 200)
    assert m1.headers["content-type"] == "application/x-msgpack"
    assert m2.headers["content-type"] == "application/x-msgpack"
    assert decode_msgpack(m1.content) == {"seq": 1}
    assert decode_msgpack(m2.content) == {"seq": 1}

    assert (e1.status_code, e2.status_code) == (204, 204)
    assert (e1.content, e2.content) == (b"", b"")
    assert calls == {"text": 1, "msgpack": 1, "empty": 1}


class _TrackingCloseStore(_AsyncRecordingStore):
    """Async store recording aclose and close calls and rejecting operations after close."""

    def __init__(self, *, use_aclose: bool = True) -> None:
        super().__init__()
        self.aclose_calls = 0
        self.close_calls = 0
        self.closed = False
        self._use_aclose = use_aclose

    async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        if self.closed:
            msg = "Store is closed"
            raise RuntimeError(msg)
        return await super().get(key, renew_for=renew_for)

    async def set(
        self,
        key: str,
        value: str | bytes,
        expires_in: int | timedelta | None = None,
    ) -> None:
        if self.closed:
            msg = "Store is closed"
            raise RuntimeError(msg)
        await super().set(key, value, expires_in=expires_in)

    async def aclose(self) -> None:
        if not self._use_aclose:
            return
        self.aclose_calls += 1
        self.closed = True

    async def close(self) -> None:
        self.close_calls += 1
        self.closed = True

    def is_closed(self) -> bool:
        """Return whether the store has been closed."""
        return self.closed


@pytest.mark.anyio
@pytest.mark.parametrize("share_via_plugin", [True, False], ids=["shared-plugin", "shared-stores-mapping"])
async def test_shared_store_stays_open_until_last_app_shuts_down(share_via_plugin: bool) -> None:
    """A store shared across two Vertebra apps stays open after app1 shuts down and closes once when app2 stops."""
    driver = _RecordingDriver()
    mem_store = MemoryStore(driver=cast("Any", driver), key_prefix="shared")
    tracking_store = _TrackingCloseStore()

    if share_via_plugin:
        plugin = StoresPlugin({"default": mem_store, "tracking": tracking_store})
        app1 = Vertebra(plugins=[plugin])
        app2 = Vertebra(plugins=[plugin])
    else:
        app1 = Vertebra(stores={"default": mem_store, "tracking": tracking_store})
        app2 = Vertebra(stores={"default": mem_store, "tracking": tracking_store})

    @app2.get("/shared-check")
    async def read_shared() -> dict[str, str]:
        await app2.stores["default"].set("k", b"still-open")
        await app2.stores["tracking"].set("t", b"alive")
        mem_val = await app2.stores["default"].get("k")
        trk_val = await app2.stores["tracking"].get("t")
        return {
            "mem": mem_val.decode() if mem_val else "",
            "trk": trk_val.decode() if trk_val else "",
        }

    await app1.startup()
    await app2.startup()

    await app1.stores["default"].set("pre", b"v1")
    await app1.stores["tracking"].set("pre", b"v2")

    await app1.shutdown()
    assert driver.closes == 0
    assert tracking_store.aclose_calls == 0
    assert tracking_store.is_closed() is False
    assert await app2.stores["default"].get("pre") == b"v1"
    assert await app2.stores["tracking"].get("pre") == b"v2"

    async with AsyncTestClient(app2) as client:
        response = await client.get("/shared-check")
        assert response.status_code == 200
        assert response.json() == {"mem": "still-open", "trk": "alive"}

    assert driver.closes == 1
    assert tracking_store.aclose_calls == 1
    assert tracking_store.is_closed() is True

    await app2.shutdown()
    assert driver.closes == 1
    assert tracking_store.aclose_calls == 1


@pytest.mark.anyio
async def test_single_app_repeated_startup_shutdown_reacquires_and_closes_cleanly() -> None:
    """Repeated startup/shutdown cycles on one app remain balanced and re-acquire stores cleanly."""
    tracking_store = _TrackingCloseStore()
    app = Vertebra(plugins=[StoresPlugin({"cache": tracking_store})])

    await app.startup()
    await app.startup()
    assert tracking_store.aclose_calls == 0

    await app.shutdown()
    assert tracking_store.aclose_calls == 1

    await app.shutdown()
    assert tracking_store.aclose_calls == 1

    tracking_store.closed = False
    await app.startup()
    assert tracking_store.aclose_calls == 1

    await app.shutdown()
    assert tracking_store.aclose_calls == 2


@pytest.mark.anyio
async def test_stores_plugin_preserves_explicit_app_store_overrides_without_mutating_plugin() -> None:
    """StoresPlugin preserves explicit per-app store overrides without mutating its shared store mapping."""
    shared_store = _TrackingCloseStore()
    override_store = _TrackingCloseStore()
    plugin = StoresPlugin({"cache": shared_store})

    app1 = Vertebra(stores={"cache": override_store}, plugins=[plugin])
    app2 = Vertebra(plugins=[plugin])

    assert plugin.stores == {"cache": shared_store}
    assert app1.stores["cache"] is override_store
    assert app2.stores["cache"] is shared_store
    assert app1.dependency_context is not None
    assert app2.dependency_context is not None
    assert app1.dependency_context.solve_sync("cache_store") is override_store
    assert app1.dependency_context.solve_sync("store") is override_store
    assert app2.dependency_context.solve_sync("cache_store") is shared_store
    assert app2.dependency_context.solve_sync("store") is shared_store

    await app1.shutdown()
    assert override_store.aclose_calls == 1
    assert shared_store.aclose_calls == 0

    await app2.shutdown()
    assert shared_store.aclose_calls == 1


@pytest.mark.anyio
async def test_shared_store_gc_of_unclosed_app_releases_claim_for_remaining_app() -> None:
    """Garbage-collecting an un-shut-down app releases its store claim so the last live app closes it."""
    tracking_store = _TrackingCloseStore()
    plugin = StoresPlugin({"cache": tracking_store})
    app2 = Vertebra(plugins=[plugin])

    def _create_ephemeral_app() -> None:
        _ = Vertebra(plugins=[plugin])

    _create_ephemeral_app()
    gc.collect()

    await app2.shutdown()
    assert tracking_store.aclose_calls == 1


def test_acquire_and_release_shared_stores_thread_safety_and_alias_dedup() -> None:
    """Concurrent acquire/release calls across threads balance cleanly and deduplicate aliases per app."""
    shared = _TrackingCloseStore()
    acquire_barrier = threading.Barrier(6)
    release_barrier = threading.Barrier(6)

    def worker(worker_id: int) -> list[Any]:
        acquire_barrier.wait()
        app_id = 10_000 + worker_id
        acquire_shared_stores(app_id, [shared, shared])
        acquire_shared_stores(app_id, [shared])
        release_barrier.wait()
        return release_shared_stores(app_id, [shared, shared])

    with ThreadPoolExecutor(max_workers=6) as pool:
        results = [fut.result() for fut in [pool.submit(worker, idx) for idx in range(6)]]

    closed_count = sum(len(item) for item in results)
    assert closed_count == 1
    assert release_shared_stores(10_000, [shared]) == []


@pytest.mark.anyio
async def test_shared_store_survives_first_shutdown_when_second_app_uses_register_plugin() -> None:
    """Dynamically registering StoresPlugin via app.register acquires shared-store refcounts."""
    tracking_store = _TrackingCloseStore()
    plugin = StoresPlugin({"cache": tracking_store})
    app1 = Vertebra(plugins=[plugin])
    app2 = Vertebra()
    app2.register(plugin)

    await app1.shutdown()
    assert tracking_store.aclose_calls == 0

    await app2.shutdown()
    assert tracking_store.aclose_calls == 1
