"""Framework key-value stores with monotonic TTL, Valkey RESP3 caching, and Redis backing."""

import contextlib
import functools
import importlib.metadata
import inspect
import sys
import threading
import weakref
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Protocol, Self, cast, runtime_checkable

from vertebra.cache import AsyncCacheStore
from vertebra.cache.backends import ttl_seconds
from vertebra.framework.di import Provider
from vertebra.framework.plugins import InitPlugin
from vertebra.framework.store_utils import register_with_litestar_store
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra.db.adapters.redis import AsyncRedisDriver, RedisConfig
    from vertebra.db.adapters.valkey import AsyncValkeyDriver, ValkeyConfig
    from vertebra.framework.config import AppConfig

__all__ = (
    "AtomicKeyValueStoreProtocol",
    "BaseKeyValueStore",
    "ExpirableStoreProtocol",
    "KeyValueStore",
    "KeyValueStoreProtocol",
    "MemoryStore",
    "NamespacedStore",
    "RedisStore",
    "StoresPlugin",
    "TableBackedStoreProtocol",
    "ValkeyStore",
    "acquire_shared_stores",
    "register_store_factory",
    "release_app_shared_stores",
    "release_shared_stores",
    "resolve_store_factory",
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


@runtime_checkable
class TableBackedStoreProtocol(ExpirableStoreProtocol, Protocol):
    """Structural protocol for table-backed key-value stores supporting schema creation."""

    async def create_table(self) -> None:
        """Create the backing database table and any expiration indexes if absent."""
        ...


_LITESTAR_STORES_REGISTERED: bool = False


class BaseKeyValueStore:
    """Thread-safe monotonic TTL store foundation with driver backing and RESP3 invalidation."""

    __slots__ = ("_cache", "_key_prefix", "_max_l1_entries")

    def __init__(
        self,
        *,
        driver: "AsyncValkeyDriver | AsyncRedisDriver | None" = None,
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
        self._max_l1_entries = max_l1_entries
        self._cache = AsyncCacheStore.from_driver(
            driver,
            key_prefix=f"{self._key_prefix}:",
            capacity=max_l1_entries,
            client_tracking=client_tracking,
            is_valkey=isinstance(self, ValkeyStore),
        )

    @property
    def driver(self) -> "AsyncValkeyDriver | AsyncRedisDriver | None":
        """Underlying Valkey or Redis driver, or None for in-memory stores."""
        return self._cache.driver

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
        config_or_url: "ValkeyConfig | str",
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
        config_or_url: "RedisConfig | str",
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

    async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        """Retrieve bytes for key if present and unexpired, optionally renewing TTL."""
        return await self._cache.get_and_renew(key, renew_for=ttl_seconds(renew_for))

    async def set(
        self,
        key: str,
        value: str | bytes,
        expires_in: int | timedelta | None = None,
    ) -> None:
        """Store value under key with an optional expiration duration."""
        raw = value.encode("utf-8") if isinstance(value, str) else bytes(value)
        await self._cache.set(key, raw, ttl=ttl_seconds(expires_in))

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
        return await self._cache.set_if_absent(key, raw, ttl=ttl_seconds(expires_in))

    async def delete(self, key: str) -> None:
        """Remove a key from both tiers."""
        await self._cache.delete(key)

    async def delete_all(self) -> None:
        """Remove all keys in the store namespace."""
        await self._cache.clear()

    async def exists(self, key: str) -> bool:
        """Check for a live entry."""
        return await self.get(key) is not None

    async def expires_in(self, key: str) -> int | None:
        """Return whole seconds until expiry, or None for a missing or permanent entry."""
        remaining = await self._cache.remaining_ttl(key)
        return None if remaining is None else int(remaining)

    async def set_many(
        self,
        mapping: Mapping[str, str | bytes],
        expires_in: int | timedelta | None = None,
    ) -> None:
        """Store multiple key-value pairs with an optional shared expiration duration."""
        if mapping:
            encoded = {
                key: value.encode() if isinstance(value, str) else bytes(value) for key, value in mapping.items()
            }
            await self._cache.set_many(encoded, ttl=ttl_seconds(expires_in))

    async def get_many(self, keys: Sequence[str]) -> dict[str, bytes | None]:
        """Return every requested key, including misses."""
        found = await self._cache.get_many(keys)
        return {key: found.get(key) for key in keys}

    def namespace(self, prefix: str) -> "NamespacedStore":
        """Return a prefix-isolated NamespacedStore view over this store."""
        return NamespacedStore(self, prefix)

    async def close(self) -> None:
        """Close the underlying driver when configured."""
        await self._cache.aclose()

    async def _delete_prefix(self, prefix: str) -> None:
        await self._cache.delete_prefix(prefix)

    @property
    def _entries(self) -> dict[str, tuple[bytes, float | None]]:
        return self._cache.l1_snapshot()

    def _on_driver_invalidate(self, keys: Sequence[str | bytes]) -> None:
        self._cache.invalidate_l1(keys)


class ValkeyStore(BaseKeyValueStore):
    """Litestar-compatible Store backed by native vertebra.db.adapters.valkey._native with RESP3 client-side caching."""

    __slots__ = ()

    def __init__(
        self,
        driver: "AsyncValkeyDriver | None" = None,
        config_or_url: "ValkeyConfig | str | None" = None,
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
    """Litestar-compatible Store backed by native vertebra.db.adapters.redis._native with RESP3 client-side caching."""

    __slots__ = ()

    def __init__(
        self,
        driver: "AsyncRedisDriver | None" = None,
        config_or_url: "RedisConfig | str | None" = None,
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
        driver: "AsyncValkeyDriver | AsyncRedisDriver | None" = None,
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
        driver: "AsyncValkeyDriver | AsyncRedisDriver | None" = None,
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

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Populate app_config.stores without mutating plugin state and register DI providers."""
        app_config.state["stores_plugin"] = self
        resolved_stores: dict[str, Any] = {}
        for name, store in self._stores.items():
            effective_store = app_config.stores.setdefault(name, store)
            resolved_stores[name] = effective_store
            named_key = self._dependency_key if name == self._default_name else f"{name}_store"
            app_config.dependencies.setdefault(
                named_key,
                Provider.value(effective_store, key=named_key, scope="app"),
            )

        if resolved_stores:
            target = self._default_name if self._default_name in resolved_stores else next(iter(resolved_stores))
            default_store = resolved_stores[target]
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


_SHARED_STORE_LOCK = threading.RLock()
_SHARED_STORE_REFS: dict[int, int] = {}
_SHARED_STORE_APPS: dict[int, set[int]] = {}
_SHARED_STORE_WEAKREFS: dict[int, weakref.ref[Any]] = {}


def acquire_shared_stores(app_id: int, stores: Iterable[Any]) -> None:
    """Acquire shared-store claims for an application instance idempotently.

    Args:
        app_id: Unique identifier of the application instance claiming ``stores``.
        stores: Store instances bound to the application.
    """
    store_list = list(stores)
    if not store_list:
        return
    with _SHARED_STORE_LOCK:
        claimed = _SHARED_STORE_APPS.setdefault(app_id, set())
        for store in store_list:
            store_id = id(store)
            if store_id in claimed:
                continue
            claimed.add(store_id)
            _SHARED_STORE_REFS[store_id] = _SHARED_STORE_REFS.get(store_id, 0) + 1
            if store_id not in _SHARED_STORE_WEAKREFS:
                with contextlib.suppress(TypeError):
                    _SHARED_STORE_WEAKREFS[store_id] = weakref.ref(
                        store,
                        functools.partial(_on_shared_store_gc, store_id=store_id),
                    )


def release_shared_stores(app_id: int, stores: Iterable[Any]) -> list[Any]:
    """Release an application's claims on ``stores`` and return those whose count hit zero.

    Args:
        app_id: Unique identifier of the releasing application instance.
        stores: Store instances bound to the application.

    Returns:
        Unique store instances ready to be closed because no live application claims them.
    """
    store_list = list(stores)
    to_close: list[Any] = []
    with _SHARED_STORE_LOCK:
        claimed = _SHARED_STORE_APPS.get(app_id)
        if not claimed:
            return to_close
        for store in store_list:
            store_id = id(store)
            if store_id not in claimed:
                continue
            claimed.remove(store_id)
            remaining = _SHARED_STORE_REFS.get(store_id, 0) - 1
            if remaining <= 0:
                _SHARED_STORE_REFS.pop(store_id, None)
                _SHARED_STORE_WEAKREFS.pop(store_id, None)
                to_close.append(store)
            else:
                _SHARED_STORE_REFS[store_id] = remaining
        if not claimed:
            _SHARED_STORE_APPS.pop(app_id, None)
    return to_close


def release_app_shared_stores(app_id: int) -> None:
    """Release all remaining store claims held by a finalized application instance.

    Args:
        app_id: Unique identifier of the finalized application instance.
    """
    with _SHARED_STORE_LOCK:
        claimed = _SHARED_STORE_APPS.pop(app_id, None)
        if not claimed:
            return
        for store_id in claimed:
            remaining = _SHARED_STORE_REFS.get(store_id, 0) - 1
            if remaining <= 0:
                _SHARED_STORE_REFS.pop(store_id, None)
                _SHARED_STORE_WEAKREFS.pop(store_id, None)
            else:
                _SHARED_STORE_REFS[store_id] = remaining


_STORE_FACTORY_GROUP = "vertebra.store_factories"
_STORE_FACTORY_LOCK = threading.Lock()
_STORE_FACTORIES: dict[str, Callable[..., TableBackedStoreProtocol]] = {}


def register_store_factory(name: str, factory: Callable[..., TableBackedStoreProtocol]) -> None:
    """Register a named factory returning a ``TableBackedStoreProtocol`` instance.

    Args:
        name: Registry key identifying the store backend (for example, ``"sqlspec"``).
        factory: Callable constructing a ``TableBackedStoreProtocol`` instance.

    Raises:
        ValueError: When ``name`` is empty or ``factory`` is not callable.
    """
    normalized = name.strip()
    if not normalized:
        msg = "Store factory name must be a non-empty string"
        raise ValueError(msg)
    raw_factory: object = factory
    if not callable(raw_factory):
        msg = f"Store factory for {normalized!r} must be callable"
        raise ValueError(msg)
    with _STORE_FACTORY_LOCK:
        _STORE_FACTORIES[normalized] = factory


def resolve_store_factory(name: str) -> Callable[..., TableBackedStoreProtocol]:
    """Resolve a registered store factory by name, falling back to entry points lazily.

    Args:
        name: Registry key identifying the store backend (for example, ``"sqlspec"``).

    Returns:
        Callable constructing a ``TableBackedStoreProtocol`` instance.

    Raises:
        ValueError: When ``name`` is empty or a discovered entry point is not callable.
        LookupError: When no registered factory or matching entry point exists for ``name``.
    """
    normalized = name.strip()
    if not normalized:
        msg = "Store factory name must be a non-empty string"
        raise ValueError(msg)
    with _STORE_FACTORY_LOCK:
        cached = _STORE_FACTORIES.get(normalized)
    if cached is not None:
        return cached

    for entry_point in importlib.metadata.entry_points(group=_STORE_FACTORY_GROUP):
        if entry_point.name != normalized:
            continue
        loaded = entry_point.load()
        if not callable(loaded):
            msg = f"Entry point {normalized!r} in {_STORE_FACTORY_GROUP!r} is not callable"
            raise ValueError(msg)
        factory = cast("Callable[..., TableBackedStoreProtocol]", loaded)
        with _STORE_FACTORY_LOCK:
            return _STORE_FACTORIES.setdefault(normalized, factory)

    msg = f"Unknown store factory {normalized!r}"
    raise LookupError(msg)


def _on_shared_store_gc(store_ref: weakref.ref[Any], *, store_id: int) -> None:
    """Prune store reference entries when a tracked store is garbage-collected."""
    with _SHARED_STORE_LOCK:
        if _SHARED_STORE_WEAKREFS.get(store_id) is not store_ref:
            return
        _SHARED_STORE_WEAKREFS.pop(store_id, None)
        _SHARED_STORE_REFS.pop(store_id, None)
        empty_apps: list[int] = []
        for app_id, claimed in _SHARED_STORE_APPS.items():
            claimed.discard(store_id)
            if not claimed:
                empty_apps.append(app_id)
        for app_id in empty_apps:
            _SHARED_STORE_APPS.pop(app_id, None)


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
    _LITESTAR_STORES_REGISTERED = True


_register_stores()
