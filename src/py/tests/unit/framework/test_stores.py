"""Unit tests for KeyValueStore, BaseKeyValueStore L1 cache, MemoryStore, and StoresPlugin."""

from __future__ import annotations

import asyncio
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
from vertebra.framework._app import Vertebra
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
)
from vertebra.server._offload import OffloadPlan, StaticMountOffloadSpec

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
    assert len(store._l1_cache) <= 64


def test_vertebra_app_import_defers_optional_stores_and_server_mounts() -> None:
    """Importing Vertebra and get does not eagerly import Litestar, Redis/Valkey adapters, or server mounts."""
    forbidden = (
        "litestar",
        "vertebra.db.adapters.redis",
        "vertebra.db.adapters.valkey",
        "vertebra.server._mounts",
        "vertebra.server._offload",
        "vertebra.server._discovery",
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

    bare_app.mount("/sub", "vertebra.framework._app:Vertebra", lazy=True)
    assert bare_app.mounts == (("/sub", "vertebra.framework._app:Vertebra", "auto"),)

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
