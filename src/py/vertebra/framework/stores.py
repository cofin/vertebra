"""Framework key-value stores with monotonic TTL, Valkey RESP3 caching, and Redis backing."""

from __future__ import annotations

import inspect
import math
import sys
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping, Sequence
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Protocol, Self, runtime_checkable

from vertebra.framework._plugins import InitPlugin
from vertebra.framework._store_utils import register_with_litestar_store
from vertebra.framework.di import Provider
from vertebra.utils.module_loader import ensure_module, lazy_exports
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra.db.adapters.redis import AsyncRedisDriver, RedisConfig
    from vertebra.db.adapters.valkey import AsyncValkeyDriver, ValkeyConfig
    from vertebra.extensions.sqlalchemy.store import SQLAlchemyStore
    from vertebra.extensions.sqlspec.store import SQLSpecStore
    from vertebra.framework._config import AppConfig

__all__ = (
    "AtomicKeyValueStoreProtocol",
    "BaseKeyValueStore",
    "ExpirableStoreProtocol",
    "KeyValueStore",
    "KeyValueStoreProtocol",
    "MemoryStore",
    "NamespacedStore",
    "RedisStore",
    "SQLAlchemyStore",
    "SQLSpecStore",
    "StoresPlugin",
    "ValkeyStore",
)


@runtime_checkable
class KeyValueStoreProtocol(Protocol):
    """Structural protocol for asynchronous key-value stores with optional TTL support."""

    async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        """Retrieve bytes for key if present and unexpired, optionally renewing TTL."""
        ...

    async def set(self, key: str, value: str | bytes, expires_in: int | timedelta | None = None) -> None:
        """Store value under key with an optional expiration duration."""
        ...

    async def delete(self, key: str) -> None:
        """Delete key from the store if present."""
        ...

    async def delete_all(self) -> None:
        """Delete all entries managed by this store."""
        ...

    async def exists(self, key: str) -> bool:
        """Return True if key exists and has not expired."""
        ...

    async def expires_in(self, key: str) -> int | None:
        """Return remaining TTL in whole seconds, or None when absent or without expiry."""
        ...


@runtime_checkable
class AtomicKeyValueStoreProtocol(KeyValueStoreProtocol, Protocol):
    """Structural protocol for key-value stores supporting atomic conditional insertion."""

    async def set_if_absent(
        self,
        key: str,
        value: str | bytes,
        expires_in: int | timedelta | None = None,
    ) -> bool:
        """Atomically store value under key only when absent or expired, returning True if claimed."""
        ...


@runtime_checkable
class ExpirableStoreProtocol(KeyValueStoreProtocol, Protocol):
    """Structural protocol for key-value stores supporting explicit expired-entry cleanup."""

    async def delete_expired(self) -> int:
        """Delete expired entries and return the number of removed records."""
        ...


_LITESTAR_STORES_REGISTERED: bool = False


class BaseKeyValueStore:
    """Thread-safe monotonic TTL store foundation with driver backing and RESP3 invalidation."""

    __slots__ = ("_client_tracking", "_driver", "_key_prefix", "_l1_cache", "_lock", "_max_l1_entries")

    def __init__(
        self,
        *,
        driver: AsyncValkeyDriver | AsyncRedisDriver | None = None,
        key_prefix: str = "vertebra",
        client_tracking: bool = True,
        max_l1_entries: int = 4096,
    ) -> None:
        if not _LITESTAR_STORES_REGISTERED and "litestar" in sys.modules:
            _register_stores()
        if max_l1_entries < 0:
            msg = f"max_l1_entries must be >= 0, got {max_l1_entries}"
            raise ValueError(msg)
        self._key_prefix = validate_identifier(key_prefix, "key_prefix", allow_hyphens=True)
        self._client_tracking = client_tracking
        self._max_l1_entries = max_l1_entries
        self._l1_cache: OrderedDict[str, tuple[bytes, float | None]] = OrderedDict()
        self._lock = threading.Lock()
        self._driver = driver
        if self._client_tracking and driver is not None:
            driver.add_invalidation_listener(self._on_driver_invalidate)

    @property
    def driver(self) -> AsyncValkeyDriver | AsyncRedisDriver | None:
        """Underlying Valkey or Redis driver, or None for in-memory stores."""
        return self._driver

    @property
    def max_l1_entries(self) -> int:
        """Maximum entry count retained in the in-process L1 cache."""
        return self._max_l1_entries

    @property
    def key_prefix(self) -> str:
        """Keyspace prefix prepended to every stored key."""
        return self._key_prefix

    @classmethod
    def from_valkey(
        cls,
        config_or_url: ValkeyConfig | str,
        *,
        key_prefix: str = "vertebra",
        client_tracking: bool = True,
        max_l1_entries: int = 4096,
    ) -> Self:
        """Create a store backed by Valkey with client-side caching."""
        valkey_mod = ensure_module("vertebra.db.adapters.valkey")
        cfg = valkey_mod.ValkeyConfig(url=config_or_url) if isinstance(config_or_url, str) else config_or_url
        return cls(
            driver=valkey_mod.AsyncValkeyDriver(cfg),
            key_prefix=key_prefix,
            client_tracking=client_tracking,
            max_l1_entries=max_l1_entries,
        )

    @classmethod
    def from_redis(
        cls,
        config_or_url: RedisConfig | str,
        *,
        key_prefix: str = "vertebra",
        client_tracking: bool = True,
        max_l1_entries: int = 4096,
    ) -> Self:
        """Create a store backed by Redis."""
        redis_mod = ensure_module("vertebra.db.adapters.redis")
        cfg = redis_mod.RedisConfig(url=config_or_url) if isinstance(config_or_url, str) else config_or_url
        return cls(
            driver=redis_mod.AsyncRedisDriver(cfg),
            key_prefix=key_prefix,
            client_tracking=client_tracking,
            max_l1_entries=max_l1_entries,
        )

    async def __aenter__(self) -> Any:
        """Enter the async context manager and return the store instance."""
        return self

    async def __aexit__(
        self,
        exc_type: object,
        exc_val: object,
        exc_tb: object,
    ) -> None:
        """Exit the async context manager and close underlying driver."""
        _ = (exc_type, exc_val, exc_tb)
        await self.close()
        return

    async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        """Retrieve bytes for key if present and unexpired, optionally renewing TTL."""
        full_key = self._make_key(key)
        now = time.monotonic()
        with self._lock:
            entry = self._l1_cache.get(full_key)
            if entry is not None:
                value, expires_at = entry
                if expires_at is not None and now >= expires_at:
                    self._l1_cache.pop(full_key, None)
                    entry = None
                else:
                    self._l1_cache.move_to_end(full_key)
        if entry is None:
            if self._driver is None:
                return None
            raw = await self._driver.get(full_key)
            if raw is None:
                return None
            val_bytes = bytes(raw)
            if renew_for is not None:
                ttl_ms = self._ttl_milliseconds(renew_for)
                new_expires = None if ttl_ms is None else time.monotonic() + ttl_ms / 1000.0
                self._l1_put(full_key, val_bytes, new_expires)
                await self._driver.set(full_key, val_bytes, px=ttl_ms)
                return val_bytes
            new_expires = None
            pttl_ms = await self._driver.pttl(full_key)
            if pttl_ms == -2:
                return None
            if pttl_ms >= 0:
                new_expires = time.monotonic() + pttl_ms / 1000.0
            self._l1_put(full_key, val_bytes, new_expires)
            return val_bytes
        value, _expires_at = entry
        if renew_for is not None:
            ttl_ms = self._ttl_milliseconds(renew_for)
            new_expires = None if ttl_ms is None else now + ttl_ms / 1000.0
            self._l1_put(full_key, value, new_expires)
            if self._driver is not None:
                await self._driver.set(full_key, value, px=ttl_ms)
        return value

    async def set(
        self,
        key: str,
        value: str | bytes,
        expires_in: int | timedelta | None = None,
    ) -> None:
        """Store value under key with an optional expiration duration."""
        raw = value.encode("utf-8") if isinstance(value, str) else bytes(value)
        full_key = self._make_key(key)
        ttl_ms = self._ttl_milliseconds(expires_in)
        expires_at = None if ttl_ms is None else time.monotonic() + ttl_ms / 1000.0
        self._l1_put(full_key, raw, expires_at)
        if self._driver is not None:
            await self._driver.set(full_key, raw, px=ttl_ms)

    async def set_if_absent(
        self,
        key: str,
        value: str | bytes,
        expires_in: int | timedelta | None = None,
    ) -> bool:
        """Atomically store ``value`` under ``key`` only when absent or expired.

        Args:
            key: Logical key within this store's keyspace.
            value: String or byte payload to store.
            expires_in: Optional positive expiration duration in seconds or as a ``timedelta``.

        Returns:
            True if the key was absent or expired and the entry was stored, False otherwise.
        """
        raw = value.encode("utf-8") if isinstance(value, str) else bytes(value)
        full_key = self._make_key(key)
        ttl_ms = self._ttl_milliseconds(expires_in)
        now = time.monotonic()
        expires_at = None if ttl_ms is None else now + ttl_ms / 1000.0
        if self._driver is not None:
            execute_cmd: Callable[..., Any] | None = getattr(self._driver, "execute_command", None)
            if execute_cmd is not None:
                if ttl_ms is not None:
                    res = await execute_cmd("SET", full_key, raw, "PX", ttl_ms, "NX")
                else:
                    res = await execute_cmd("SET", full_key, raw, "NX")
            else:
                set_fn: Any = self._driver.set
                res = await set_fn(full_key, raw, px=ttl_ms, nx=True)
            acquired = res is not None and res is not False
            if acquired:
                self._l1_put(full_key, raw, expires_at)
            return acquired
        with self._lock:
            existing = self._l1_cache.get(full_key)
            if existing is not None:
                _existing_val, existing_expires_at = existing
                if existing_expires_at is None or now < existing_expires_at:
                    return False
                self._l1_cache.pop(full_key, None)
            if self._max_l1_entries == 0:
                return True
            self._l1_cache[full_key] = (raw, expires_at)
            self._l1_cache.move_to_end(full_key)
            while len(self._l1_cache) > self._max_l1_entries:
                self._l1_cache.popitem(last=False)
            return True

    async def delete(self, key: str) -> None:
        """Delete key from the store if present."""
        full_key = self._make_key(key)
        with self._lock:
            self._l1_cache.pop(full_key, None)
        if self._driver is not None:
            await self._driver.delete(full_key)

    async def delete_all(self) -> None:
        """Delete every key under this store's key_prefix with prefix-scoped SCAN and UNLINK."""
        with self._lock:
            self._l1_cache.clear()
        if self._driver is None:
            return
        pattern = f"{self._key_prefix}:*"
        cursor = 0
        while True:
            cursor, keys = await self._driver.scan(cursor, match=pattern, count=500)
            if keys:
                await self._driver.unlink(*keys)
            if cursor == 0:
                break

    async def exists(self, key: str) -> bool:
        """Return True if key exists and has not expired."""
        return (await self.get(key)) is not None

    async def expires_in(self, key: str) -> int | None:
        """Return remaining TTL in seconds, or None when missing or expired."""
        full_key = self._make_key(key)
        with self._lock:
            entry = self._l1_cache.get(full_key)
            if entry is not None:
                _value, expires_at = entry
                if expires_at is None:
                    return None
                remaining = expires_at - time.monotonic()
                if remaining <= 0:
                    self._l1_cache.pop(full_key, None)
                    return None
                return int(remaining)
        if self._driver is not None:
            pttl_ms = await self._driver.pttl(full_key)
            if pttl_ms in (-2, -1):
                return None
            return int(max(0, pttl_ms // 1000))
        return None

    async def set_many(
        self,
        mapping: Mapping[str, str | bytes],
        expires_in: int | timedelta | None = None,
    ) -> None:
        """Store multiple key-value pairs with an optional shared expiration duration."""
        for key, value in mapping.items():
            await self.set(key, value, expires_in=expires_in)

    async def get_many(self, keys: Sequence[str]) -> dict[str, bytes | None]:
        """Retrieve multiple keys in a single batch dictionary."""
        result: dict[str, bytes | None] = {}
        for key in keys:
            result[key] = await self.get(key)
        return result

    def namespace(self, prefix: str) -> NamespacedStore:
        """Return a prefix-isolated NamespacedStore view over this store."""
        return NamespacedStore(self, prefix)

    async def close(self) -> None:
        """Close the underlying driver when configured."""
        if self._driver is not None:
            await self._driver.close()

    async def _delete_prefix(self, prefix: str) -> None:
        """Delete entries whose logical key starts with ``prefix``."""
        full_prefix = self._make_key(prefix)
        with self._lock:
            matching = [key for key in self._l1_cache if key.startswith(full_prefix)]
            for key in matching:
                self._l1_cache.pop(key, None)
        if self._driver is None:
            return
        pattern = f"{full_prefix}*"
        cursor = 0
        while True:
            cursor, keys = await self._driver.scan(cursor, match=pattern, count=500)
            if keys:
                await self._driver.unlink(*keys)
            if cursor == 0:
                break

    @property
    def _entries(self) -> OrderedDict[str, tuple[bytes, float | None]]:
        """Underlying ordered L1 cache entries mapping."""
        return self._l1_cache

    def _make_key(self, key: str) -> str:
        """Return the driver key <key_prefix>:<key>."""
        return f"{self._key_prefix}:{key}"

    @staticmethod
    def _ttl_milliseconds(expires_in: int | timedelta | None) -> int | None:
        """Convert expires_in to whole milliseconds, rounding up."""
        if expires_in is None:
            return None
        seconds = expires_in.total_seconds() if isinstance(expires_in, timedelta) else float(expires_in)
        if seconds <= 0:
            raise ValueError("expires_in must be a positive duration")
        return math.ceil(seconds * 1000)

    def _l1_put(self, full_key: str, value: bytes, expires_at: float | None) -> None:
        """Insert or update an L1 cache entry and evict oldest entries past max_l1_entries."""
        if self._max_l1_entries == 0:
            return
        with self._lock:
            self._l1_cache[full_key] = (value, expires_at)
            self._l1_cache.move_to_end(full_key)
            while len(self._l1_cache) > self._max_l1_entries:
                self._l1_cache.popitem(last=False)

    def _on_driver_invalidate(self, keys: Any) -> None:
        """Evict local cache entries matching invalidated keys."""
        with self._lock:
            for key in keys:
                str_key = key.decode("utf-8") if isinstance(key, bytes) else str(key)
                self._l1_cache.pop(str_key, None)


class ValkeyStore(BaseKeyValueStore):
    """Litestar-compatible Store backed by native vertebra._valkey with RESP3 client-side caching."""

    __slots__ = ()

    def __init__(
        self,
        driver: AsyncValkeyDriver | None = None,
        config_or_url: ValkeyConfig | str | None = None,
        *,
        key_prefix: str = "vertebra",
        client_tracking: bool = True,
        max_l1_entries: int = 4096,
    ) -> None:
        if driver is not None:
            resolved_driver = driver
        else:
            valkey_mod = ensure_module("vertebra.db.adapters.valkey")
            if config_or_url is not None:
                cfg = valkey_mod.ValkeyConfig(url=config_or_url) if isinstance(config_or_url, str) else config_or_url
            else:
                cfg = valkey_mod.ValkeyConfig()
            resolved_driver = valkey_mod.AsyncValkeyDriver(cfg)
        super().__init__(
            driver=resolved_driver,
            key_prefix=key_prefix,
            client_tracking=client_tracking,
            max_l1_entries=max_l1_entries,
        )

    @classmethod
    def from_url(
        cls,
        url: str,
        *,
        key_prefix: str = "vertebra",
        client_tracking: bool = True,
        max_l1_entries: int = 4096,
    ) -> Self:
        """Create a ValkeyStore from a valkey:// connection URL."""
        return cls(
            config_or_url=url,
            key_prefix=key_prefix,
            client_tracking=client_tracking,
            max_l1_entries=max_l1_entries,
        )


class RedisStore(BaseKeyValueStore):
    """Litestar-compatible Store backed by native vertebra._redis with RESP3 client-side caching."""

    __slots__ = ()

    def __init__(
        self,
        driver: AsyncRedisDriver | None = None,
        config_or_url: RedisConfig | str | None = None,
        *,
        key_prefix: str = "vertebra",
        client_tracking: bool = True,
        max_l1_entries: int = 4096,
    ) -> None:
        if driver is not None:
            resolved_driver = driver
        else:
            redis_mod = ensure_module("vertebra.db.adapters.redis")
            if config_or_url is not None:
                cfg = redis_mod.RedisConfig(url=config_or_url) if isinstance(config_or_url, str) else config_or_url
            else:
                cfg = redis_mod.RedisConfig()
            resolved_driver = redis_mod.AsyncRedisDriver(cfg)
        super().__init__(
            driver=resolved_driver,
            key_prefix=key_prefix,
            client_tracking=client_tracking,
            max_l1_entries=max_l1_entries,
        )

    @classmethod
    def from_url(
        cls,
        url: str,
        *,
        key_prefix: str = "vertebra",
        client_tracking: bool = True,
        max_l1_entries: int = 4096,
    ) -> Self:
        """Create a RedisStore from a redis:// connection URL."""
        return cls(
            config_or_url=url,
            key_prefix=key_prefix,
            client_tracking=client_tracking,
            max_l1_entries=max_l1_entries,
        )


class MemoryStore(BaseKeyValueStore):
    """In-memory monotonic TTL store conforming to Litestar Store protocol."""

    __slots__ = ()

    def __init__(
        self,
        *,
        driver: AsyncValkeyDriver | AsyncRedisDriver | None = None,
        key_prefix: str = "vertebra",
        client_tracking: bool = False,
        max_l1_entries: int = 4096,
    ) -> None:
        super().__init__(
            driver=driver,
            key_prefix=key_prefix,
            client_tracking=client_tracking,
            max_l1_entries=max_l1_entries,
        )


class KeyValueStore(BaseKeyValueStore):
    """Lock-free monotonic TTL store with optional Valkey/Redis backing and RESP3 invalidation."""

    __slots__ = ()

    def __init__(
        self,
        *,
        driver: AsyncValkeyDriver | AsyncRedisDriver | None = None,
        key_prefix: str = "vertebra",
        client_tracking: bool = True,
        max_l1_entries: int = 4096,
    ) -> None:
        super().__init__(
            driver=driver,
            key_prefix=key_prefix,
            client_tracking=client_tracking,
            max_l1_entries=max_l1_entries,
        )


class NamespacedStore:
    """Prefix-isolated view over any ``KeyValueStoreProtocol`` implementation."""

    __slots__ = ("_namespace", "_store")

    def __init__(self, store: KeyValueStoreProtocol, namespace: str) -> None:
        if not _LITESTAR_STORES_REGISTERED and "litestar" in sys.modules:
            _register_stores()
        self._store = store
        self._namespace = namespace.strip(":")

    @property
    def namespace(self) -> str:
        """Configured keyspace prefix with leading/trailing colons stripped."""
        return self._namespace

    @property
    def store(self) -> KeyValueStoreProtocol:
        """Underlying key-value store wrapped by this namespace view."""
        return self._store

    async def __aenter__(self) -> Self:
        """Enter the async context manager and return the namespaced store view."""
        return self

    async def __aexit__(
        self,
        exc_type: object,
        exc_val: object,
        exc_tb: object,
    ) -> None:
        """Exit the async context manager and close the underlying store when supported."""
        _ = (exc_type, exc_val, exc_tb)
        await self.close()

    async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        """Retrieve bytes for the namespaced key."""
        return await self._store.get(self._qualify(key), renew_for=renew_for)

    async def set(self, key: str, value: str | bytes, expires_in: int | timedelta | None = None) -> None:
        """Store a value under the namespaced key."""
        await self._store.set(self._qualify(key), value, expires_in=expires_in)

    async def set_if_absent(
        self,
        key: str,
        value: str | bytes,
        expires_in: int | timedelta | None = None,
    ) -> bool:
        """Atomically store ``value`` under the namespaced key only when absent or expired.

        Raises:
            NotImplementedError: When the wrapped store does not implement ``AtomicKeyValueStoreProtocol``.
        """
        if isinstance(self._store, AtomicKeyValueStoreProtocol):
            return await self._store.set_if_absent(self._qualify(key), value, expires_in=expires_in)
        msg = f"{type(self._store).__name__} does not support atomic set_if_absent"
        raise NotImplementedError(msg)

    async def delete(self, key: str) -> None:
        """Delete the namespaced key."""
        await self._store.delete(self._qualify(key))

    async def delete_all(self) -> None:
        """Delete keys scoped to this namespace when supported, otherwise clear the backing store."""
        if isinstance(self._store, (BaseKeyValueStore, NamespacedStore)):
            await self._store._delete_prefix(f"{self._namespace}:")
            return
        await self._store.delete_all()

    async def exists(self, key: str) -> bool:
        """Return True if the namespaced key exists and has not expired."""
        return await self._store.exists(self._qualify(key))

    async def expires_in(self, key: str) -> int | None:
        """Return remaining TTL in seconds for the namespaced key, or None if absent or permanent."""
        return await self._store.expires_in(self._qualify(key))

    async def close(self) -> None:
        """Close the backing store when it exposes ``aclose`` or ``close``."""
        close_fn = getattr(self._store, "aclose", None) or getattr(self._store, "close", None)
        if callable(close_fn):
            result = close_fn()
            if inspect.isawaitable(result):
                await result

    async def aclose(self) -> None:
        """Async alias closing the backing store when supported."""
        await self.close()

    def _qualify(self, key: str) -> str:
        """Prepend this view's namespace prefix to ``key``."""
        return f"{self._namespace}:{key}"

    async def _delete_prefix(self, prefix: str) -> None:
        """Delete keys under a nested namespace prefix when backed by a prefix-aware store."""
        if isinstance(self._store, (BaseKeyValueStore, NamespacedStore)):
            await self._store._delete_prefix(f"{self._namespace}:{prefix}")
            return
        await self._store.delete_all()


class StoresPlugin(InitPlugin):
    """Init plugin registering key-value stores in app.stores, state, DI, and graceful shutdown."""

    __slots__ = ("_default_name", "_dependency_key", "_stores")

    def __init__(
        self,
        stores: Mapping[str, KeyValueStoreProtocol] | KeyValueStoreProtocol | None = None,
        *,
        default_name: str = "default",
        dependency_key: str = "store",
    ) -> None:
        """Initialize the stores plugin with a single store, mapping of named stores, or default MemoryStore."""
        self._default_name = default_name
        self._dependency_key = dependency_key
        if stores is None:
            self._stores: dict[str, KeyValueStoreProtocol] = {default_name: MemoryStore()}
        elif isinstance(stores, Mapping):
            self._stores = dict(stores)
        else:
            self._stores = {default_name: stores}

    @property
    def stores(self) -> dict[str, KeyValueStoreProtocol]:
        """Shallow copy of configured key-value stores keyed by alias."""
        return dict(self._stores)

    def get(self, name: str | None = None) -> KeyValueStoreProtocol:
        """Return the store registered under name or the default store."""
        target = self._default_name if name is None else name
        if target in self._stores:
            return self._stores[target]
        if name is None and self._stores:
            return next(iter(self._stores.values()))
        msg = f"Unknown store alias {target!r}"
        raise KeyError(msg)

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        """Populate app_config.stores for automatic shutdown and register DI providers."""
        app_config.state["stores_plugin"] = self
        for name, store in self._stores.items():
            app_config.stores[name] = store
            named_key = self._dependency_key if name == self._default_name else f"{name}_store"
            app_config.dependencies.setdefault(
                named_key,
                Provider.value(store, key=named_key, scope="app"),
            )

        if self._stores:
            default_store = self.get()
            app_config.dependencies.setdefault(
                self._dependency_key,
                Provider.value(default_store, key=self._dependency_key, scope="app"),
            )
            app_config.dependencies.setdefault(
                KeyValueStoreProtocol,
                Provider.value(default_store, key=KeyValueStoreProtocol, scope="app"),
            )
            if isinstance(default_store, AtomicKeyValueStoreProtocol):
                app_config.dependencies.setdefault(
                    AtomicKeyValueStoreProtocol,
                    Provider.value(default_store, key=AtomicKeyValueStoreProtocol, scope="app"),
                )
            if isinstance(default_store, ExpirableStoreProtocol):
                app_config.dependencies.setdefault(
                    ExpirableStoreProtocol,
                    Provider.value(default_store, key=ExpirableStoreProtocol, scope="app"),
                )
            if isinstance(default_store, BaseKeyValueStore):
                app_config.dependencies.setdefault(
                    BaseKeyValueStore,
                    Provider.value(default_store, key=BaseKeyValueStore, scope="app"),
                )
            app_config.dependencies.setdefault(
                type(default_store),
                Provider.value(default_store, key=type(default_store), scope="app"),
            )
        return app_config


_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "SQLAlchemyStore": ("vertebra.extensions.sqlalchemy.store", "SQLAlchemyStore"),
    "SQLSpecStore": ("vertebra.extensions.sqlspec.store", "SQLSpecStore"),
}


def _register_stores() -> None:
    """Register stores with Litestar Store ABC when Litestar is already loaded."""
    global _LITESTAR_STORES_REGISTERED
    if _LITESTAR_STORES_REGISTERED or "litestar" not in sys.modules:
        return
    for store_cls in (
        BaseKeyValueStore,
        MemoryStore,
        ValkeyStore,
        RedisStore,
        KeyValueStore,
        NamespacedStore,
    ):
        register_with_litestar_store(store_cls)
    sqlspec_mod = sys.modules.get("vertebra.extensions.sqlspec.store")
    sqlspec_cls = getattr(sqlspec_mod, "SQLSpecStore", None) if sqlspec_mod is not None else None
    if isinstance(sqlspec_cls, type):
        register_with_litestar_store(sqlspec_cls)
    _LITESTAR_STORES_REGISTERED = True


_register_stores()
__getattr__, __dir__ = lazy_exports(__name__, __all__, _LAZY_EXPORTS)
