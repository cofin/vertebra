"""Vertebra Store adapter for Litestar response caching and AsyncCacheStore-backed KV stores."""

import math
import os
import sys
import threading
import time
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Self, cast

from vertebra.cache import AsyncCacheStore
from vertebra.cache.backends import ttl_seconds
from vertebra.extensions.web.host_bind import HostBindingSpec, make_host_binder
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module, import_optional
from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Mapping, Sequence

    from litestar.stores.base import Store as _LitestarStore

    from vertebra.db.adapters.redis import RedisConfig
    from vertebra.db.adapters.valkey import ValkeyConfig
    from vertebra.storage import AsyncObjectStore, AsyncReadableFile, StorageConfig

__all__ = (
    "MemoryStore",
    "ObjectKVStore",
    "ObjectStoreFileSystemAdapter",
    "RedisStore",
    "ResponseCacheStore",
    "ValkeyStore",
    "swap_response_cache_store",
)

_FS_SUBCLASS_LOCK = threading.Lock()
_FS_SUBCLASS_CACHE: dict[tuple[type[Any], type[Any]], type[Any]] = {}


def _resolve_filesystem_subclass[T](cls: type[T]) -> type[T]:
    fs_mod = import_optional("litestar.file_system")
    base_fs_cls = getattr(fs_mod, "BaseFileSystem", None) if fs_mod is not None else None
    if not isinstance(base_fs_cls, type) or base_fs_cls in cls.__mro__:
        return cls
    key = (cls, base_fs_cls)
    cached = _FS_SUBCLASS_CACHE.get(key)
    if cached is not None:
        return cast("type[T]", cached)
    with _FS_SUBCLASS_LOCK:
        cached = _FS_SUBCLASS_CACHE.get(key)
        if cached is not None:
            return cast("type[T]", cached)
        subcls = type(
            cls.__name__,
            (cls, base_fs_cls),
            {
                "__slots__": (),
                "__module__": cls.__module__,
                "__qualname__": cls.__qualname__,
            },
        )
        _FS_SUBCLASS_CACHE[key] = subcls
        return cast("type[T]", subcls)


def _validate_byte_range(start: int, end: int) -> None:
    if start < 0:
        raise ValueError("start must be >= 0")
    if end < -1:
        raise ValueError("end must be >= -1")


class ObjectStoreFileSystemAdapter:
    """Read-only async filesystem exposing a confined virtual object-store root."""

    __slots__ = ("_base_path", "_store")

    def __new__(cls, *args: Any, **kwargs: Any) -> Self:
        """Lazily bind Litestar 3 BaseFileSystem ABC without eager module imports."""
        _ = (args, kwargs)
        return super().__new__(_resolve_filesystem_subclass(cls))

    def __init__(self, store: "AsyncObjectStore | StorageConfig | str", *, base_path: str = "") -> None:
        self._store = _resolve_object_store(store)
        if base_path.startswith("/") or "\\" in base_path or ".." in base_path.split("/"):
            raise ValueError("base_path must be a relative prefix without parent segments")
        self._base_path = "/".join(part for part in base_path.split("/") if part and part != ".")

    async def info(self, path: str | os.PathLike[str], **kwargs: Any) -> dict[str, Any]:
        """Return stat information for a file or a populated directory prefix."""
        _ = kwargs
        key = self._resolve_key(path)
        size = 0
        mtime = 0.0
        kind = "directory"
        if key != self._base_path:
            try:
                meta = await self._store.head(key)
            except FileNotFoundError:
                prefix = key + "/"
                items, _ = await self._store.list_page(prefix, limit=1)
                if not any(item.path.startswith(prefix) for item in items):
                    raise FileNotFoundError(os.fspath(path)) from None
            else:
                size = meta.size
                mtime = datetime.fromisoformat(meta.last_modified).timestamp() if meta.last_modified else 0.0
                kind = "file"
        return {
            "name": os.fspath(path),
            "size": size,
            "type": kind,
            "mtime": mtime,
            "created": 0.0,
            "gid": 0,
            "ino": 0,
            "is_symlink": False,
            "islink": False,
            "mode": 0,
            "nlink": 0,
            "uid": 0,
        }

    async def read_bytes(self, path: str | os.PathLike[str], start: int = 0, end: int = -1) -> bytes:
        """Read bytes in ``[start, end)``, where ``end == -1`` reads through EOF."""
        _validate_byte_range(start, end)
        key = self._resolve_key(path)
        if end != -1 and start >= end:
            await self._store.head(key)
            return b""
        if start == 0 and end == -1:
            return await self._store.get(key)
        meta = await self._store.head(key)
        size = meta.size
        if start >= size:
            return b""
        stop = size if end == -1 else min(end, size)
        if start >= stop:
            return b""
        return await self._store.get_range(key, start, stop - start)

    async def iter(
        self, path: str | os.PathLike[str], chunksize: int, start: int = 0, end: int = -1
    ) -> "AsyncGenerator[bytes, None]":
        """Yield chunks of at most ``chunksize`` bytes over ``[start, end)``."""
        if chunksize <= 0:
            raise ValueError("chunksize must be > 0")
        _validate_byte_range(start, end)
        key = self._resolve_key(path)
        if end != -1 and start >= end:
            await self._store.head(key)
            return
        if start == 0 and end == -1:
            async for chunk in self._store.get_stream(key, chunk_size=chunksize):
                yield chunk.to_bytes()
            return
        meta = await self._store.head(key)
        size = meta.size
        if start >= size:
            return
        stop = size if end == -1 else min(end, size)
        offset = start
        while offset < stop:
            length = min(chunksize, stop - offset)
            data = await self._store.get_range(key, offset, length)
            if not data:
                break
            yield data
            offset += len(data)

    async def open(
        self, file: str | os.PathLike[str], mode: str = "rb", buffering: int = -1, **kwargs: Any
    ) -> "AsyncReadableFile":
        """Open a native asynchronous reader with nonblocking synchronous seek/tell."""
        _ = (buffering, kwargs)
        if mode != "rb":
            raise ValueError("Object store files support only rb mode")
        key = self._resolve_key(file)
        meta = await self._store.head(key)
        return self._store.open_reader(key, size=meta.size)

    def _resolve_key(self, path: str | os.PathLike[str]) -> str:
        raw = os.fspath(path)
        if ".." in raw.split("/") or "\\" in raw:
            raise FileNotFoundError(raw)
        relative = "/".join(part for part in raw.split("/") if part and part != ".")
        return "/".join(part for part in (self._base_path, relative) if part)


def swap_response_cache_store(
    app: Any,
    store: "MemoryStore | None" = None,
) -> "MemoryStore | None":
    """Replace Litestar's default response_cache MemoryStore with Vertebra's MemoryStore."""
    stores = getattr(app, "stores", None)
    if stores is None:
        return None
    cache_cfg = getattr(app, "response_cache_config", None)
    store_name = getattr(cache_cfg, "store", "response_cache") if cache_cfg is not None else "response_cache"
    internal_dict = getattr(stores, "_stores", None)
    if not isinstance(internal_dict, dict):
        if isinstance(stores, dict):
            internal_dict = stores
        else:
            return None

    memory_store_cls = cast("type[MemoryStore]", __getattr__("MemoryStore"))
    mem_mod = import_optional("litestar.stores.memory")
    litestar_mem_cls = getattr(mem_mod, "MemoryStore", None) if mem_mod is not None else None
    current = internal_dict.get(store_name)
    is_memory_store = (litestar_mem_cls is not None and isinstance(current, litestar_mem_cls)) or (
        type(current).__name__ == "MemoryStore" and not isinstance(current, memory_store_cls)
    )
    if is_memory_store or store is not None:
        replacement = store if store is not None else memory_store_cls()
        internal_dict[store_name] = replacement
        return replacement
    if isinstance(current, memory_store_cls):
        return current
    return None


class _AsyncCacheStoreAdapter:
    """Litestar Store adapter delegating key-value operations to ``AsyncCacheStore``."""

    __slots__ = ("_cache", "_capacity", "_client_tracking", "_key_prefix", "_l1_url", "_url")

    def __init__(
        self,
        *,
        url: str = "memory://",
        l1_url: str | None = None,
        driver: Any = None,
        key_prefix: str = "vertebra",
        client_tracking: bool = True,
        capacity: int = 2048,
        _validated_prefix: str | None = None,
    ) -> None:
        self._key_prefix = (
            _validated_prefix
            if _validated_prefix is not None
            else validate_identifier(key_prefix, "key_prefix", allow_hyphens=True)
        )
        self._client_tracking = client_tracking
        self._capacity = capacity
        self._url = url
        self._l1_url = l1_url
        prefix = f"{self._key_prefix}:"
        if driver is not None:
            valkey_driver_mod = sys.modules.get("vertebra.db.adapters.valkey.driver")
            valkey_driver_cls = getattr(valkey_driver_mod, "AsyncValkeyDriver", None) if valkey_driver_mod else None
            self._cache = AsyncCacheStore.from_driver(
                driver,
                key_prefix=prefix,
                capacity=capacity,
                client_tracking=client_tracking,
                is_valkey=isinstance(valkey_driver_cls, type) and isinstance(driver, valkey_driver_cls),
            )
        else:
            self._cache = AsyncCacheStore(url, l1_url=l1_url, capacity=capacity, key_prefix=prefix)
            active = self._cache.driver
            if client_tracking and active is not None and hasattr(active, "add_invalidation_listener"):
                active.add_invalidation_listener(self._cache.invalidate_l1)

    @property
    def driver(self) -> Any:
        """Underlying Valkey or Redis driver when configured."""
        return self._cache.driver

    @property
    def key_prefix(self) -> str:
        """Namespace prepended to every stored key."""
        return self._key_prefix

    def with_namespace(self, namespace: str) -> Self:
        """Return an isolated child store scoped under ``namespace`` sharing any backing driver."""
        clean_ns = validate_identifier(namespace, "namespace", allow_hyphens=True)
        child_prefix = f"{self._key_prefix}:{clean_ns}"
        child = self.__class__.__new__(self.__class__)
        _AsyncCacheStoreAdapter.__init__(
            child,
            url=self._url,
            l1_url=self._l1_url,
            driver=self.driver,
            client_tracking=self._client_tracking,
            capacity=self._capacity,
            _validated_prefix=child_prefix,
        )
        return child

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

    async def set(
        self,
        key: str,
        value: str | bytes,
        expires_in: int | timedelta | None = None,
    ) -> None:
        """Store value under key with an optional expiration duration."""
        raw = value.encode("utf-8") if isinstance(value, str) else bytes(value)
        await self._cache.set(key, raw, ttl=ttl_seconds(expires_in))

    async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        """Renew expiring entries only, preserving permanent keys."""
        return await self._cache.get_and_renew(key, renew_for=ttl_seconds(renew_for), renew_only_expiring=True)

    async def delete(self, key: str) -> None:
        """Delete key from the store if present."""
        await self._cache.delete(key)

    async def delete_all(self) -> None:
        """Delete every key under this store's key_prefix with prefix-scoped SCAN and UNLINK."""
        await self._cache.clear()

    async def exists(self, key: str) -> bool:
        """Return True if key exists and has not expired."""
        return await self._cache.has(key)

    async def expires_in(self, key: str) -> int | None:
        """Return remaining TTL in seconds, or None when missing or expired."""
        remaining = await self._cache.remaining_ttl(key)
        if remaining is None:
            return None
        return max(0, int(remaining))

    async def set_many(
        self,
        mapping: "Mapping[str, str | bytes]",
        expires_in: int | timedelta | None = None,
    ) -> None:
        """Store multiple key-value pairs with an optional shared expiration duration."""
        if not mapping:
            return
        encoded = {
            key: value.encode("utf-8") if isinstance(value, str) else bytes(value) for key, value in mapping.items()
        }
        await self._cache.set_many(encoded, ttl=ttl_seconds(expires_in))

    async def get_many(self, keys: "Sequence[str]") -> dict[str, bytes | None]:
        """Retrieve multiple keys in a single batch dictionary."""
        if not keys:
            return {}
        found = await self._cache.get_many(keys)
        return {key: found.get(key) for key in keys}

    async def close(self) -> None:
        """Close the underlying cache store and driver connections."""
        await self._cache.aclose()


class _MemoryStoreImpl(_AsyncCacheStoreAdapter):
    """Litestar store backed by AsyncCacheStore with optional Valkey/Redis backing."""

    __slots__ = ()

    def __init__(
        self,
        *,
        driver: Any = None,
        url: str = "memory://",
        l1_url: str | None = None,
        key_prefix: str = "vertebra",
        client_tracking: bool = False,
        capacity: int = 2048,
    ) -> None:
        super().__init__(
            url=url,
            l1_url=l1_url,
            driver=driver,
            key_prefix=key_prefix,
            client_tracking=client_tracking,
            capacity=capacity,
        )

    @classmethod
    def from_valkey(
        cls,
        config_or_url: "ValkeyConfig | str",
        *,
        key_prefix: str = "vertebra",
        client_tracking: bool = True,
    ) -> Self:
        """Create a store backed by Valkey with client-side caching."""
        driver_cls, config_cls = _get_valkey_classes()
        return cls(
            driver=_resolve_cache_driver(driver_cls, config_cls, None, config_or_url),
            key_prefix=key_prefix,
            client_tracking=client_tracking,
        )

    @classmethod
    def from_redis(
        cls,
        config_or_url: "RedisConfig | str",
        *,
        key_prefix: str = "vertebra",
        client_tracking: bool = True,
    ) -> Self:
        """Create a store backed by Redis."""
        driver_cls, config_cls = _get_redis_classes()
        return cls(
            driver=_resolve_cache_driver(driver_cls, config_cls, None, config_or_url),
            key_prefix=key_prefix,
            client_tracking=client_tracking,
        )


class _DriverStoreImpl[DriverT, ConfigT](_AsyncCacheStoreAdapter):
    """Shared base for Valkey and Redis Litestar stores backed by AsyncCacheStore."""

    __slots__ = ()
    _driver_module: str
    _driver_attr: str
    _config_attr: str

    def __init__(
        self,
        driver: DriverT | None = None,
        config_or_url: ConfigT | str | None = None,
        *,
        key_prefix: str = "vertebra",
        client_tracking: bool = True,
        capacity: int = 2048,
    ) -> None:
        driver_cls, config_cls = self._resolve_driver_classes()
        super().__init__(
            driver=_resolve_cache_driver(driver_cls, config_cls, driver, config_or_url),
            key_prefix=key_prefix,
            client_tracking=client_tracking,
            capacity=capacity,
        )

    @classmethod
    def _resolve_driver_classes(cls) -> tuple[type[Any], type[Any]]:
        mod = ensure_module(cls._driver_module)
        return getattr(mod, cls._driver_attr), getattr(mod, cls._config_attr)

    @classmethod
    def from_url(cls, url: str, *, key_prefix: str = "vertebra", client_tracking: bool = True) -> Self:
        """Create a store from a connection URL."""
        return cls(config_or_url=url, key_prefix=key_prefix, client_tracking=client_tracking)


class _ValkeyStoreImpl(_DriverStoreImpl["Any", "ValkeyConfig"]):
    """Litestar-compatible Store backed by AsyncCacheStore and native Valkey driver."""

    __slots__ = ()
    _driver_module = "vertebra.db.adapters.valkey"
    _driver_attr = "AsyncValkeyDriver"
    _config_attr = "ValkeyConfig"


class _RedisStoreImpl(_DriverStoreImpl["Any", "RedisConfig"]):
    """Litestar-compatible Store backed by AsyncCacheStore and native Redis driver."""

    __slots__ = ()
    _driver_module = "vertebra.db.adapters.redis"
    _driver_attr = "AsyncRedisDriver"
    _config_attr = "RedisConfig"


class _ResponseCacheStoreImpl(_MemoryStoreImpl):
    """Litestar response cache store backed by AsyncCacheStore fast memory/SHM cache."""

    __slots__ = ()


class _ObjectKVStoreImpl:
    """Litestar key/value store with persistent, versioned wall-clock expiration."""

    __slots__ = ("_prefix", "_store")

    def __init__(self, store: "AsyncObjectStore | StorageConfig | str", *, namespace: str | None = None) -> None:
        self._store = _resolve_object_store(store)
        self._prefix = "vertebra-store/"
        if namespace is not None:
            self._prefix += validate_identifier(namespace, "namespace", allow_dots=False, allow_hyphens=True) + "/"

    def with_namespace(self, namespace: str) -> "ObjectKVStore":
        """Return an isolated child sharing this store's backend."""
        child = type(self)(self._store, namespace=namespace)
        child._prefix = self._prefix + child._prefix.removeprefix("vertebra-store/")
        return cast("ObjectKVStore", child)

    async def set(self, key: str, value: str | bytes, expires_in: int | timedelta | None = None) -> None:
        """Store bytes and their optional deadline in one authoritative envelope."""
        deadline = None
        if expires_in is not None:
            seconds = expires_in.total_seconds() if isinstance(expires_in, timedelta) else expires_in
            deadline = self._now_ms() + math.ceil(seconds * 1000)
        payload = value.encode("utf-8") if isinstance(value, str) else value
        attributes = {} if deadline is None else {"vertebra-expires-at-ms": str(deadline)}
        await self._store.put(
            self._make_key(key), b"VTBSTORE\x01" + encode_msgpack_bytes((deadline, payload)), attributes=attributes
        )

    async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        """Read live bytes, renewing only entries with an existing expiration."""
        entry = await self._load(key)
        if entry is None:
            return None
        deadline, payload = entry
        if renew_for is not None and deadline is not None:
            await self.set(key, payload, expires_in=renew_for)
        return payload

    async def delete(self, key: str) -> None:
        """Delete a logical key, allowing absent keys."""
        await self._store.delete(self._make_key(key))

    async def delete_all(self) -> None:
        """Delete this namespace and its descendants through bounded pages."""
        cursor = None
        while True:
            items, cursor = await self._store.list_page(self._prefix, cursor=cursor, limit=1000)
            for item in items:
                if item.path.startswith(self._prefix):
                    await self._store.delete(item.path)
            if cursor is None:
                break

    async def exists(self, key: str) -> bool:
        """Return whether a live entry exists, including empty payloads."""
        return await self._load(key) is not None

    async def expires_in(self, key: str) -> int | None:
        """Return whole remaining seconds for a live expiring entry."""
        entry = await self._load(key)
        if entry is None or entry[0] is None:
            return None
        return max(0, int((entry[0] - self._now_ms()) / 1000))

    def _make_key(self, key: str) -> str:
        return self._prefix + "~" + key.encode("utf-8").hex()

    @staticmethod
    def _now_ms() -> int:
        return math.floor(time.time() * 1000)

    async def _load(self, key: str) -> tuple[int | None, bytes] | None:
        try:
            raw = await self._store.get(self._make_key(key))
        except FileNotFoundError:
            return None
        if not raw.startswith(b"VTBSTORE\x01"):
            raise ValueError("Invalid object store envelope magic or version")
        entry: tuple[int | None, bytes] = decode_msgpack(raw[9:], type=tuple[int | None, bytes])
        if entry[0] is not None and self._now_ms() >= entry[0]:
            await self.delete(key)
            return None
        return entry


def _resolve_cache_driver(driver_cls: type[Any], config_cls: type[Any], driver: Any, config_or_url: Any) -> Any:
    if driver is not None:
        return driver
    if config_or_url is None:
        return driver_cls(config_cls())
    cfg = config_cls(url=config_or_url) if isinstance(config_or_url, str) else config_or_url
    return driver_cls(cfg)


def _get_redis_classes() -> tuple[type[Any], type[Any]]:
    mod = ensure_module("vertebra.db.adapters.redis")
    return mod.AsyncRedisDriver, mod.RedisConfig


def _get_valkey_classes() -> tuple[type[Any], type[Any]]:
    mod = ensure_module("vertebra.db.adapters.valkey")
    return mod.AsyncValkeyDriver, mod.ValkeyConfig


def _get_object_store_cls() -> type[Any]:
    mod = ensure_module("vertebra.storage")
    return cast("type[Any]", mod.AsyncObjectStore)


def _resolve_object_store(store: "AsyncObjectStore | StorageConfig | str | None") -> "AsyncObjectStore":
    """Resolve an explicit backend without silently selecting a default."""
    if store is None or store == "":
        raise ImproperConfigurationError("An explicit object store configuration is required")
    store_cls = _get_object_store_cls()
    return cast("AsyncObjectStore", store if isinstance(store, store_cls) else store_cls(store))


if TYPE_CHECKING:

    class MemoryStore(_MemoryStoreImpl, _LitestarStore):
        """Litestar store backed by AsyncCacheStore with optional Valkey/Redis backing."""

    class ValkeyStore(_ValkeyStoreImpl, _LitestarStore):
        """Litestar-compatible Store backed by AsyncCacheStore and native Valkey driver."""

    class RedisStore(_RedisStoreImpl, _LitestarStore):
        """Litestar-compatible Store backed by AsyncCacheStore and native Redis driver."""

    class ResponseCacheStore(_ResponseCacheStoreImpl, MemoryStore):
        """Litestar response cache store backed by AsyncCacheStore fast memory/SHM cache."""

    class ObjectKVStore(_ObjectKVStoreImpl, _LitestarStore):
        """Litestar key/value store with persistent, versioned wall-clock expiration."""


def _litestar_store_spec(impl_cls: type[Any]) -> HostBindingSpec:
    return HostBindingSpec(
        impl_cls=impl_cls, host_module="litestar.stores.base", host_attr="Store", package="litestar", slots=()
    )


__getattr__, __dir__ = make_host_binder(
    __name__,
    {
        "MemoryStore": _litestar_store_spec(_MemoryStoreImpl),
        "ValkeyStore": _litestar_store_spec(_ValkeyStoreImpl),
        "RedisStore": _litestar_store_spec(_RedisStoreImpl),
        "ObjectKVStore": _litestar_store_spec(_ObjectKVStoreImpl),
        "ResponseCacheStore": HostBindingSpec(impl_cls=_ResponseCacheStoreImpl, base_name="MemoryStore", slots=()),
    },
    exports=__all__,
)
