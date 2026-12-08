"""Django CacheBackend supporting full synchronous and *a-prefixed asynchronous cache operations."""

from __future__ import annotations

import math
import pickle
from collections.abc import Iterable, Mapping, Sequence
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Literal, cast

from vertebra.cache import AsyncCacheStore, SyncCacheStore
from vertebra.cache._prefix import resolve_relative_key_prefix
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module, import_optional
from vertebra.utils.serializers import (
    decode_json,
    decode_msgpack,
    encode_json_bytes,
    encode_msgpack_bytes,
)

if TYPE_CHECKING:
    from django.core.cache.backends.base import BaseCache as _BaseCache

__all__ = ("CacheBackend",)

_cache_base_module = import_optional("django.core.cache.backends.base")
if not TYPE_CHECKING:
    _BaseCache = _cache_base_module.BaseCache if _cache_base_module is not None else object

DEFAULT_TIMEOUT: Any = (
    getattr(_cache_base_module, "DEFAULT_TIMEOUT", object()) if _cache_base_module is not None else object()
)


class CacheBackend(_BaseCache):
    """Drop-in Django cache backend backed by ``SyncCacheStore`` and ``AsyncCacheStore``."""

    def __init__(self, server: str | Sequence[str] = "", params: Mapping[str, Any] | None = None) -> None:
        """Initialize CacheBackend with server location URL (or list of URLs) and Django params."""
        if _cache_base_module is None:
            ensure_module("django.core.cache.backends.base", package="django")
        cfg = dict(params or {})
        super().__init__(cfg)
        raw_timeout = cfg.get("timeout", cfg.get("TIMEOUT", 300))
        if isinstance(raw_timeout, float) and not isinstance(raw_timeout, bool):
            self.default_timeout = raw_timeout
        elif isinstance(raw_timeout, timedelta):
            self.default_timeout = raw_timeout.total_seconds()
        self._location = server
        options = dict(cfg.get("OPTIONS") or {})
        l1_location = options.get("L1_LOCATION")

        raw_serializer = str(options.get("SERIALIZER", "msgpack")).strip().lower()
        if raw_serializer not in _VALID_SERIALIZERS:
            msg = f"Unsupported cache serializer {raw_serializer!r}; expected one of 'msgpack', 'json', or 'pickle'"
            raise ImproperConfigurationError(msg)
        self._serializer: _SerializerKind = cast("_SerializerKind", raw_serializer)

        raw_location = _normalize_location(server)
        resolved_url = "memory://" if not raw_location or raw_location.startswith("vertebra://") else raw_location

        prefix = str(options.get("KEY_PREFIX") or cfg.get("KEY_PREFIX") or "django")
        normalized_prefix = prefix.strip(":") or "django"

        self._sync_store = SyncCacheStore(
            resolved_url,
            l1_url=l1_location,
            key_prefix=normalized_prefix,
            default_ttl=None,
        )
        self._async_store = AsyncCacheStore.from_sync(self._sync_store)

    @property
    def serializer(self) -> str:
        """Active cache payload serializer name."""
        return self._serializer

    def add(
        self,
        key: str,
        value: Any,
        timeout: Any = DEFAULT_TIMEOUT,
        version: int | None = None,
    ) -> bool:
        """Atomically store ``value`` only if ``key`` is not already present."""
        full_key = self._store_key(key, version=version)
        should_store, ttl_sec = self._resolve_relative_ttl(timeout)
        if not should_store:
            return not bool(self._sync_store.has(full_key))
        return bool(self._sync_store.add(full_key, _encode_value(value, serializer=self._serializer), ttl=ttl_sec))

    async def aadd(
        self,
        key: str,
        value: Any,
        timeout: Any = DEFAULT_TIMEOUT,
        version: int | None = None,
    ) -> bool:
        """Asynchronously and atomically store ``value`` only if ``key`` is not already present."""
        full_key = self._store_key(key, version=version)
        should_store, ttl_sec = self._resolve_relative_ttl(timeout)
        if not should_store:
            return not bool(await self._async_store.has(full_key))
        return bool(
            await self._async_store.add(full_key, _encode_value(value, serializer=self._serializer), ttl=ttl_sec)
        )

    def get(self, key: str, default: Any = None, version: int | None = None) -> Any:
        """Synchronously fetch key from the cache."""
        full_key = self._store_key(key, version=version)
        raw = self._sync_store.get(full_key)
        return default if raw is None else _decode_value(raw, serializer=self._serializer)

    async def aget(self, key: str, default: Any = None, version: int | None = None) -> Any:
        """Asynchronously fetch key from the cache."""
        full_key = self._store_key(key, version=version)
        raw = await self._async_store.get(full_key)
        return default if raw is None else _decode_value(raw, serializer=self._serializer)

    def set(
        self,
        key: str,
        value: Any,
        timeout: Any = DEFAULT_TIMEOUT,
        version: int | None = None,
    ) -> None:
        """Synchronously store value under key."""
        full_key = self._store_key(key, version=version)
        should_store, ttl_sec = self._resolve_relative_ttl(timeout)
        if not should_store:
            self._sync_store.delete(full_key)
            return
        self._sync_store.set(full_key, _encode_value(value, serializer=self._serializer), ttl=ttl_sec)

    async def aset(
        self,
        key: str,
        value: Any,
        timeout: Any = DEFAULT_TIMEOUT,
        version: int | None = None,
    ) -> None:
        """Asynchronously store value under key."""
        full_key = self._store_key(key, version=version)
        should_store, ttl_sec = self._resolve_relative_ttl(timeout)
        if not should_store:
            await self._async_store.delete(full_key)
            return
        await self._async_store.set(full_key, _encode_value(value, serializer=self._serializer), ttl=ttl_sec)

    def touch(
        self,
        key: str,
        timeout: Any = DEFAULT_TIMEOUT,
        version: int | None = None,
    ) -> bool:
        """Update expiration timestamp for key without modifying value."""
        full_key = self._store_key(key, version=version)
        should_store, ttl_sec = self._resolve_relative_ttl(timeout)
        if not should_store:
            return bool(self._sync_store.delete(full_key))
        return bool(self._sync_store.touch(full_key, ttl=ttl_sec))

    async def atouch(
        self,
        key: str,
        timeout: Any = DEFAULT_TIMEOUT,
        version: int | None = None,
    ) -> bool:
        """Asynchronously update expiration timestamp for key without modifying value."""
        full_key = self._store_key(key, version=version)
        should_store, ttl_sec = self._resolve_relative_ttl(timeout)
        if not should_store:
            return bool(await self._async_store.delete(full_key))
        return bool(await self._async_store.touch(full_key, ttl=ttl_sec))

    def delete(self, key: str, version: int | None = None) -> bool:
        """Delete key and return True if it existed."""
        full_key = self._store_key(key, version=version)
        return bool(self._sync_store.delete(full_key))

    async def adelete(self, key: str, version: int | None = None) -> bool:
        """Asynchronously delete key and return True if it existed."""
        full_key = self._store_key(key, version=version)
        return bool(await self._async_store.delete(full_key))

    def get_many(self, keys: Iterable[str], version: int | None = None) -> dict[str, Any]:
        """Synchronously fetch multiple keys in a single batched store call."""
        key_pairs = [(k, self._store_key(k, version=version)) for k in keys]
        if not key_pairs:
            return {}
        fetched = self._sync_store.get_many([store_k for _, store_k in key_pairs])
        return {
            orig_k: _decode_value(fetched[store_k], serializer=self._serializer)
            for orig_k, store_k in key_pairs
            if store_k in fetched
        }

    async def aget_many(self, keys: Iterable[str], version: int | None = None) -> dict[str, Any]:
        """Asynchronously fetch multiple keys in a single batched store call."""
        key_pairs = [(k, self._store_key(k, version=version)) for k in keys]
        if not key_pairs:
            return {}
        fetched = await self._async_store.get_many([store_k for _, store_k in key_pairs])
        return {
            orig_k: _decode_value(fetched[store_k], serializer=self._serializer)
            for orig_k, store_k in key_pairs
            if store_k in fetched
        }

    def set_many(
        self,
        data: Mapping[str, Any],
        timeout: Any = DEFAULT_TIMEOUT,
        version: int | None = None,
    ) -> list[str]:
        """Synchronously store multiple key/value pairs in a single batched store call."""
        if not data:
            return []
        should_store, ttl_sec = self._resolve_relative_ttl(timeout)
        if not should_store:
            self._sync_store.delete_many([self._store_key(k, version=version) for k in data])
            return []
        entries = {
            self._store_key(k, version=version): _encode_value(v, serializer=self._serializer) for k, v in data.items()
        }
        self._sync_store.set_many(entries, ttl=ttl_sec)
        return []

    async def aset_many(
        self,
        data: Mapping[str, Any],
        timeout: Any = DEFAULT_TIMEOUT,
        version: int | None = None,
    ) -> list[str]:
        """Asynchronously store multiple key/value pairs in a single batched store call."""
        if not data:
            return []
        should_store, ttl_sec = self._resolve_relative_ttl(timeout)
        if not should_store:
            await self._async_store.delete_many([self._store_key(k, version=version) for k in data])
            return []
        entries = {
            self._store_key(k, version=version): _encode_value(v, serializer=self._serializer) for k, v in data.items()
        }
        await self._async_store.set_many(entries, ttl=ttl_sec)
        return []

    def delete_many(self, keys: Iterable[str], version: int | None = None) -> None:
        """Synchronously delete multiple keys in a single batched store call."""
        store_keys = [self._store_key(k, version=version) for k in keys]
        if store_keys:
            self._sync_store.delete_many(store_keys)

    async def adelete_many(self, keys: Iterable[str], version: int | None = None) -> None:
        """Asynchronously delete multiple keys in a single batched store call."""
        store_keys = [self._store_key(k, version=version) for k in keys]
        if store_keys:
            await self._async_store.delete_many(store_keys)

    def has_key(self, key: str, version: int | None = None) -> bool:
        """Return True if unexpired key exists in cache."""
        full_key = self._store_key(key, version=version)
        return bool(self._sync_store.has(full_key))

    async def ahas_key(self, key: str, version: int | None = None) -> bool:
        """Asynchronously return True if unexpired key exists in cache."""
        full_key = self._store_key(key, version=version)
        return bool(await self._async_store.has(full_key))

    def incr(self, key: str, delta: int = 1, version: int | None = None) -> int:
        """Increment integer value for ``key``, raising ``ValueError`` when absent."""
        full_key = self._store_key(key, version=version)
        if not self._sync_store.has(full_key):
            msg = f"Key '{key}' not found"
            raise ValueError(msg)
        return self._sync_store.incr(full_key, delta)

    async def aincr(self, key: str, delta: int = 1, version: int | None = None) -> int:
        """Asynchronously increment integer value for ``key``, raising ``ValueError`` when absent."""
        full_key = self._store_key(key, version=version)
        if not await self._async_store.has(full_key):
            msg = f"Key '{key}' not found"
            raise ValueError(msg)
        return await self._async_store.incr(full_key, delta)

    def decr(self, key: str, delta: int = 1, version: int | None = None) -> int:
        """Decrement integer value for ``key``, raising ``ValueError`` when absent."""
        return self.incr(key, delta=-delta, version=version)

    async def adecr(self, key: str, delta: int = 1, version: int | None = None) -> int:
        """Asynchronously decrement integer value for ``key``, raising ``ValueError`` when absent."""
        return await self.aincr(key, delta=-delta, version=version)

    def clear(self) -> None:
        """Clear all entries matching backend key_prefix."""
        self._sync_store.clear()

    async def aclear(self) -> None:
        """Asynchronously clear all entries matching backend key_prefix."""
        await self._async_store.clear()

    def close(self, **kwargs: Any) -> None:
        """Close driver connections."""
        _ = kwargs
        self._sync_store.close()

    async def aclose(self, **kwargs: Any) -> None:
        """Asynchronously close driver connections."""
        _ = kwargs
        await self._async_store.aclose()

    def _store_key(self, key: str, version: int | None = None) -> str:
        """Build a validated Django cache key without duplicating the backing store's prefix."""
        full_key = self.make_and_validate_key(key, version=version)
        return resolve_relative_key_prefix(self._sync_store, full_key, owns_store=False)

    def _resolve_relative_ttl(self, timeout: Any) -> tuple[bool, float | None]:
        """Resolve a Django timeout argument into ``(should_store, relative_seconds)``.

        Returns ``(True, None)`` when ``timeout`` is ``None`` (cache forever), ``(False, 0.0)``
        when ``timeout <= 0`` (expire immediately / do not store), and ``(True, seconds)``
        for positive relative durations.
        """
        effective = self.default_timeout if timeout == DEFAULT_TIMEOUT else timeout
        if effective is None:
            return True, None
        if isinstance(effective, bool):
            msg = "timeout value must be a number or None, not bool."
            raise TypeError(msg)
        raw_seconds = effective.total_seconds() if isinstance(effective, timedelta) else float(effective)
        if math.isnan(raw_seconds) or math.isinf(raw_seconds):
            msg = "timeout value must be a finite number or None."
            raise ValueError(msg)
        if raw_seconds <= 0:
            return False, 0.0
        return True, raw_seconds


type _SerializerKind = Literal["msgpack", "json", "pickle"]

_VALID_SERIALIZERS: frozenset[str] = frozenset({"msgpack", "json", "pickle"})
_MSGPACK_PREFIX = b"vtb:mp:\x01"
_JSON_PREFIX = b"vtb:js:\x01"
_PICKLE_PREFIX = b"vtb:pk:\x01"


def __getattr__(name: str) -> Any:
    """Lazily resolve optional Django BaseCache classes on demand."""
    if name == "BaseCache":
        return ensure_module("django.core.cache.backends.base", package="django").BaseCache
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)


def _normalize_location(server: str | Sequence[str]) -> str:
    """Normalize a string or sequence ``CACHES[alias]['LOCATION']`` into a primary URL string."""
    if isinstance(server, str):
        return server.strip()
    if isinstance(server, Sequence):
        for entry in server:
            text = str(entry).strip()
            if text:
                return text
        return ""
    return str(server).strip()


def _encode_value(value: Any, *, serializer: _SerializerKind = "msgpack") -> bytes:
    """Encode plain integers as ASCII bytes for atomic counter compatibility and frame other values."""
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value).encode("ascii")
    if serializer == "json":
        return _JSON_PREFIX + encode_json_bytes(value)
    if serializer == "pickle":
        return _PICKLE_PREFIX + pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL)
    return _MSGPACK_PREFIX + encode_msgpack_bytes(value)


def _decode_value(raw: bytes, *, serializer: _SerializerKind = "msgpack") -> Any:
    """Decode framed payloads or ASCII integer counters returned by ``vertebra.cache``."""
    if raw.startswith(_MSGPACK_PREFIX):
        return decode_msgpack(raw[len(_MSGPACK_PREFIX) :])
    if raw.startswith(_JSON_PREFIX):
        return decode_json(raw[len(_JSON_PREFIX) :])
    if raw.startswith(_PICKLE_PREFIX):
        if serializer != "pickle":
            msg = "Refusing to deserialize pickled cache payload unless OPTIONS['SERIALIZER'] == 'pickle'"
            raise ValueError(msg)
        return pickle.loads(raw[len(_PICKLE_PREFIX) :])
    return int(raw.decode("ascii"))
