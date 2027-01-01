"""Dual sync and async CacheBackend and Flask-Caching BaseCache adapter for Flask applications."""

import functools
import inspect
from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast

from vertebra.cache import AsyncCacheStore, SyncCacheStore
from vertebra.cache.keys import resolve_relative_key_prefix
from vertebra.extensions.web.cache_codec import (
    FLASK_CACHE_PREFIXES,
    CacheSerializer,
    decode_framed_value,
    decode_simple_value,
    encode_framed_value,
    encode_simple_value,
    validate_serializer,
)
from vertebra.extensions.web.cache_store import resolve_cache_ttl
from vertebra.extensions.web.host_bind import HostBindingSpec, make_host_binder
from vertebra.extensions.web.sync_bridge import run_coro_sync
from vertebra.utils.module_loader import ensure_module, import_optional
from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping

    from flask_caching.backends.base import BaseCache

__all__ = (
    "CacheBackend",
    "CacheSerializer",
    "FlaskCachingBackend",
)

_MISS = object()


class CacheBackend:
    """Thread-safe in-memory and Valkey/Redis cache backend with sync and ``a*``-prefixed async methods."""

    __slots__ = (
        "_default_timeout",
        "_key_prefix",
        "_local",
        "_remote_clear",
        "_remote_client",
        "_remote_delete",
        "_remote_flushdb",
        "_remote_get",
        "_remote_mget",
        "_remote_mset",
        "_remote_scan",
        "_remote_scan_match_kwarg",
        "_remote_set",
        "_remote_set_many",
        "_remote_set_many_ttl_kwarg",
        "_remote_unlink",
        "_serializer",
    )

    def __init__(
        self,
        *,
        default_timeout: int = 300,
        key_prefix: str = "vtb:flask:",
        remote_client: Any = None,
        serializer: CacheSerializer = "json",
        max_entries: int = 4096,
    ) -> None:
        if max_entries < 1:
            msg = "max_entries must be at least 1"
            raise ValueError(msg)
        self._default_timeout = default_timeout
        self._key_prefix = key_prefix
        self._serializer: CacheSerializer = validate_serializer(serializer)
        self._local: SyncCacheStore | None = (
            SyncCacheStore("memory://", capacity=max_entries, key_prefix="flask:") if remote_client is None else None
        )
        self._bind_remote_client(remote_client)

    @property
    def serializer(self) -> CacheSerializer:
        """Configured serialization format."""
        return self._serializer

    def get(self, key: str, default: Any = None) -> Any:
        """Synchronously retrieve ``key`` from the cache."""
        full_key = self._prefixed(key)
        if self._remote_get is not None:
            raw_remote = _call_remote_sync(self._remote_get, full_key)
            return default if raw_remote is None else decode_simple_value(raw_remote, self._serializer)
        raw = self._local.get(full_key) if self._local is not None else None
        return default if raw is None else decode_simple_value(raw, self._serializer)

    async def aget(self, key: str, default: Any = None) -> Any:
        """Asynchronously retrieve ``key`` from the cache."""
        if self._remote_get is not None:
            raw = await _call_remote_async(self._remote_get, self._prefixed(key))
            return default if raw is None else decode_simple_value(raw, self._serializer)
        return self.get(key, default)

    def set(self, key: str, value: Any, timeout: int | None = None) -> bool:
        """Synchronously store ``value`` under ``key`` without duplicating into memory when remote is set."""
        raw = encode_simple_value(value, self._serializer)
        full_key = self._prefixed(key)
        effective = self._effective_timeout(timeout)
        if self._remote_set is not None:
            _call_remote_sync(self._remote_set, full_key, raw, ex=effective)
            return True
        if self._local is not None:
            self._local.set(full_key, raw, ttl=effective)
            return True
        return False

    async def aset(self, key: str, value: Any, timeout: int | None = None) -> bool:
        """Asynchronously store ``value`` under ``key`` without duplicating into memory when remote is set."""
        raw = encode_simple_value(value, self._serializer)
        full_key = self._prefixed(key)
        effective = self._effective_timeout(timeout)
        if self._remote_set is not None:
            await _call_remote_async(self._remote_set, full_key, raw, ex=effective)
            return True
        if self._local is not None:
            self._local.set(full_key, raw, ttl=effective)
            return True
        return False

    def delete(self, key: str) -> bool:
        """Synchronously remove ``key`` from the cache."""
        full_key = self._prefixed(key)
        if self._remote_delete is not None:
            return bool(_call_remote_sync(self._remote_delete, full_key))
        return self._local.delete(full_key) if self._local is not None else False

    async def adelete(self, key: str) -> bool:
        """Asynchronously remove ``key`` from the cache."""
        full_key = self._prefixed(key)
        if self._remote_delete is not None:
            return bool(await _call_remote_async(self._remote_delete, full_key))
        return self._local.delete(full_key) if self._local is not None else False

    def get_many(self, *keys: str) -> list[Any]:
        """Synchronously retrieve multiple keys in positional order using batch calls when supported."""
        if not keys:
            return []
        full_keys = [self._prefixed(k) for k in keys]
        if self._remote_client is not None:
            if self._remote_mget is not None:
                raw_values = _call_remote_sync(self._remote_mget, full_keys)
                return _decode_mget_values(raw_values, len(full_keys), self._serializer)
            return [self.get(k) for k in keys]
        if self._local is None:
            return [None for _ in keys]
        raw_map = self._local.get_many(full_keys)
        return [decode_simple_value(raw_map[fk], self._serializer) if fk in raw_map else None for fk in full_keys]

    async def aget_many(self, *keys: str) -> list[Any]:
        """Asynchronously retrieve multiple keys in positional order using batch calls when supported."""
        if not keys:
            return []
        full_keys = [self._prefixed(k) for k in keys]
        if self._remote_client is not None:
            if self._remote_mget is not None:
                raw_values = await _call_remote_async(self._remote_mget, full_keys)
                return _decode_mget_values(raw_values, len(full_keys), self._serializer)
            return [await self.aget(k) for k in keys]
        return self.get_many(*keys)

    def set_many(self, mapping: "Mapping[str, Any]", timeout: int | None = None) -> bool:
        """Synchronously store multiple key-value pairs using batch calls when supported."""
        if not mapping:
            return True
        encoded = {self._prefixed(k): encode_simple_value(v, self._serializer) for k, v in mapping.items()}
        effective = self._effective_timeout(timeout)
        if self._remote_client is not None:
            if effective is None and self._remote_mset is not None:
                _call_remote_sync(self._remote_mset, encoded)
                return True
            if self._remote_set_many is not None:
                _call_remote_sync(self._remote_set_many, encoded, **{self._remote_set_many_ttl_kwarg: effective})
                return True
            if self._remote_set is not None:
                for fk, raw in encoded.items():
                    _call_remote_sync(self._remote_set, fk, raw, ex=effective)
                return True
        if self._local is not None:
            self._local.set_many(encoded, ttl=effective)
            return True
        return False

    async def aset_many(self, mapping: "Mapping[str, Any]", timeout: int | None = None) -> bool:
        """Asynchronously store multiple key-value pairs using batch calls when supported."""
        if not mapping:
            return True
        encoded = {self._prefixed(k): encode_simple_value(v, self._serializer) for k, v in mapping.items()}
        effective = self._effective_timeout(timeout)
        if self._remote_client is not None:
            if effective is None and self._remote_mset is not None:
                await _call_remote_async(self._remote_mset, encoded)
                return True
            if self._remote_set_many is not None:
                await _call_remote_async(self._remote_set_many, encoded, **{self._remote_set_many_ttl_kwarg: effective})
                return True
            if self._remote_set is not None:
                for fk, raw in encoded.items():
                    await _call_remote_async(self._remote_set, fk, raw, ex=effective)
                return True
        if self._local is not None:
            self._local.set_many(encoded, ttl=effective)
            return True
        return False

    def delete_many(self, *keys: "Iterable[str] | str") -> bool:
        """Synchronously delete multiple keys using batch calls when supported."""
        flat = _flatten_keys(keys)
        if not flat:
            return True
        full_keys = [self._prefixed(k) for k in flat]
        if self._remote_client is not None:
            if self._remote_unlink is not None:
                _call_remote_sync(self._remote_unlink, *full_keys)
                return True
            if self._remote_delete is not None:
                try:
                    _call_remote_sync(self._remote_delete, *full_keys)
                except TypeError:
                    for fk in full_keys:
                        _call_remote_sync(self._remote_delete, fk)
                return True
        if self._local is not None:
            self._local.delete_many(full_keys)
            return True
        return False

    async def adelete_many(self, *keys: "Iterable[str] | str") -> bool:
        """Asynchronously delete multiple keys using batch calls when supported."""
        flat = _flatten_keys(keys)
        if not flat:
            return True
        full_keys = [self._prefixed(k) for k in flat]
        if self._remote_client is not None:
            if self._remote_unlink is not None:
                await _call_remote_async(self._remote_unlink, *full_keys)
                return True
            if self._remote_delete is not None:
                try:
                    await _call_remote_async(self._remote_delete, *full_keys)
                except TypeError:
                    for fk in full_keys:
                        await _call_remote_async(self._remote_delete, fk)
                return True
        if self._local is not None:
            self._local.delete_many(full_keys)
            return True
        return False

    def clear(self) -> bool:
        """Synchronously clear all cached entries."""
        if self._remote_client is not None:
            self._clear_remote_sync()
            return True
        if self._local is not None:
            self._local.clear()
        return True

    async def aclear(self) -> bool:
        """Asynchronously clear all cached entries."""
        if self._remote_client is not None:
            await self._clear_remote_async()
            return True
        if self._local is not None:
            self._local.clear()
        return True

    def cached(
        self,
        *,
        timeout: int | None = None,
        key_prefix: str = "view:",
    ) -> "Callable[[Callable[..., Any]], Callable[..., Any]]":
        """Decorator caching synchronous or asynchronous function return values."""
        return _build_cached_decorator(self, timeout=timeout, key_prefix=key_prefix)

    def _bind_remote_client(self, remote_client: Any) -> None:
        self._remote_client = remote_client
        self._remote_get: Any = _optional_method(remote_client, "get")
        self._remote_set: Any = _optional_method(remote_client, "set")
        self._remote_delete: Any = _optional_method(remote_client, "delete")
        self._remote_mget: Any = _optional_method(remote_client, "mget")
        self._remote_mset: Any = _optional_method(remote_client, "mset")
        self._remote_set_many: Any = _optional_method(remote_client, "set_many")
        self._remote_set_many_ttl_kwarg: str = (
            _resolve_set_many_ttl_kwarg(remote_client) if self._remote_set_many is not None else "timeout"
        )
        self._remote_unlink: Any = _optional_method(remote_client, "unlink")
        self._remote_scan: Any = _optional_method(remote_client, "scan")
        self._remote_scan_match_kwarg: str = (
            _resolve_scan_match_kwarg(self._remote_scan) if self._remote_scan is not None else "match"
        )
        self._remote_clear: Any = _optional_method(remote_client, "clear")
        self._remote_flushdb: Any = _optional_method(remote_client, "flushdb")

    def _prefixed(self, key: str) -> str:
        return f"{self._key_prefix}{key}"

    def _effective_timeout(self, timeout: int | None) -> int | None:
        effective = self._default_timeout if timeout is None else timeout
        return effective if effective > 0 else None

    def _clear_remote_sync(self) -> None:
        if self._remote_client is None:
            return
        if self._key_prefix and self._remote_scan is not None:
            cursor = 0
            pattern = f"{self._key_prefix}*"
            match_kwarg = self._remote_scan_match_kwarg
            batch_delete = True
            while True:
                try:
                    next_cursor, keys = _call_remote_sync(self._remote_scan, cursor, **{match_kwarg: pattern})
                except TypeError:
                    if match_kwarg != "match":
                        raise
                    match_kwarg = "match_pattern"
                    self._remote_scan_match_kwarg = match_kwarg
                    next_cursor, keys = _call_remote_sync(self._remote_scan, cursor, **{match_kwarg: pattern})
                str_keys = [k.decode("utf-8") if isinstance(k, bytes) else str(k) for k in keys]
                if str_keys:
                    if self._remote_unlink is not None:
                        _call_remote_sync(self._remote_unlink, *str_keys)
                    elif self._remote_delete is not None:
                        if batch_delete:
                            try:
                                _call_remote_sync(self._remote_delete, *str_keys)
                            except TypeError:
                                batch_delete = False
                                for item_key in str_keys:
                                    _call_remote_sync(self._remote_delete, item_key)
                        else:
                            for item_key in str_keys:
                                _call_remote_sync(self._remote_delete, item_key)
                cursor = int(next_cursor)
                if cursor == 0:
                    break
            return
        if self._remote_clear is not None:
            _call_remote_sync(self._remote_clear)
        elif self._remote_flushdb is not None:
            _call_remote_sync(self._remote_flushdb)

    async def _clear_remote_async(self) -> None:
        if self._remote_client is None:
            return
        if self._key_prefix and self._remote_scan is not None:
            cursor = 0
            pattern = f"{self._key_prefix}*"
            match_kwarg = self._remote_scan_match_kwarg
            batch_delete = True
            while True:
                try:
                    next_cursor, keys = await _call_remote_async(self._remote_scan, cursor, **{match_kwarg: pattern})
                except TypeError:
                    if match_kwarg != "match":
                        raise
                    match_kwarg = "match_pattern"
                    self._remote_scan_match_kwarg = match_kwarg
                    next_cursor, keys = await _call_remote_async(self._remote_scan, cursor, **{match_kwarg: pattern})
                str_keys = [k.decode("utf-8") if isinstance(k, bytes) else str(k) for k in keys]
                if str_keys:
                    if self._remote_unlink is not None:
                        await _call_remote_async(self._remote_unlink, *str_keys)
                    elif self._remote_delete is not None:
                        if batch_delete:
                            try:
                                await _call_remote_async(self._remote_delete, *str_keys)
                            except TypeError:
                                batch_delete = False
                                for item_key in str_keys:
                                    await _call_remote_async(self._remote_delete, item_key)
                        else:
                            for item_key in str_keys:
                                await _call_remote_async(self._remote_delete, item_key)
                cursor = int(next_cursor)
                if cursor == 0:
                    break
            return
        if self._remote_clear is not None:
            await _call_remote_async(self._remote_clear)
        elif self._remote_flushdb is not None:
            await _call_remote_async(self._remote_flushdb)


class _FlaskCachingBackendImpl:
    """Drop-in ``CACHE_TYPE`` backend class compatible with ``Flask-Caching``."""

    default_timeout: int
    ignore_delete_many_errors: bool

    def __init__(
        self,
        default_timeout: int | timedelta = 300,
        *,
        ignore_delete_many_errors: bool = False,
        key_prefix: str = "vtb:flask:",
        url: str = "memory://",
        store: SyncCacheStore | None = None,
        capacity: int = 2048,
        serializer: CacheSerializer = "msgpack",
    ) -> None:
        base_mod = ensure_module("flask_caching.backends.base", package="flask-caching")
        base_mod.BaseCache.__init__(
            self,
            default_timeout=default_timeout,
            ignore_delete_many_errors=ignore_delete_many_errors,
        )
        self._serializer: CacheSerializer = validate_serializer(serializer)
        self._key_prefix = str(key_prefix)
        owns_store = store is None
        store_prefix = self._key_prefix if self._key_prefix.strip() else "vtb:flask:"
        self._store = (
            store
            if store is not None
            else SyncCacheStore(
                url,
                capacity=capacity,
                default_ttl=None,
                key_prefix=store_prefix,
            )
        )
        self._relative_prefix = resolve_relative_key_prefix(self._store, self._key_prefix, owns_store=owns_store)
        self._async_store = AsyncCacheStore.from_sync(self._store)

    @property
    def serializer(self) -> CacheSerializer:
        """Configured value serialization format."""
        return self._serializer

    @classmethod
    def factory(
        cls,
        app: Any,
        config: dict[str, Any],
        args: list[Any],
        kwargs: dict[str, Any],
    ) -> "FlaskCachingBackend":
        """Construct a ``FlaskCachingBackend`` from Flask-Caching configuration."""
        _ = app
        opts = dict(kwargs)
        default_timeout = opts.pop("default_timeout", config.get("CACHE_DEFAULT_TIMEOUT", 300))
        ignore_delete_many_errors = bool(
            opts.pop("ignore_delete_many_errors", config.get("CACHE_IGNORE_ERRORS", False))
        )
        key_prefix = str(opts.pop("key_prefix", config.get("CACHE_KEY_PREFIX", "vtb:flask:")))
        url = str(opts.pop("url", config.get("CACHE_REDIS_URL") or config.get("CACHE_VERTEBRA_URL") or "memory://"))
        store = opts.pop("store", None)
        raw_serializer = opts.pop("serializer", config.get("CACHE_SERIALIZER"))
        serializer = validate_serializer("msgpack" if raw_serializer is None else str(raw_serializer))
        return cast(
            "FlaskCachingBackend",
            cast("Any", cls)(
                *args,
                default_timeout=default_timeout,
                ignore_delete_many_errors=ignore_delete_many_errors,
                key_prefix=key_prefix,
                url=url,
                store=store,
                serializer=serializer,
                **opts,
            ),
        )

    def get(self, key: str, default: Any = None) -> Any:
        """Synchronously retrieve ``key`` from the cache, returning ``default`` on miss."""
        raw = self._store.get(self._prefixed(key))
        return default if raw is None else self._decode(raw)

    async def aget(self, key: str, default: Any = None) -> Any:
        """Asynchronously retrieve ``key`` from the cache, returning ``default`` on miss."""
        raw = await self._async_store.get(self._prefixed(key))
        return default if raw is None else self._decode(raw)

    def set(self, key: str, value: Any, timeout: int | timedelta | None = None) -> bool:
        """Synchronously store ``value`` under ``key``."""
        full_key = self._prefixed(key)
        should_store, ttl_sec = self._resolve_ttl(timeout)
        if not should_store:
            self._store.delete(full_key)
            return True
        self._store.set(full_key, self._encode(value), ttl=ttl_sec)
        return True

    async def aset(self, key: str, value: Any, timeout: int | timedelta | None = None) -> bool:
        """Asynchronously store ``value`` under ``key``."""
        full_key = self._prefixed(key)
        should_store, ttl_sec = self._resolve_ttl(timeout)
        if not should_store:
            await self._async_store.delete(full_key)
            return True
        await self._async_store.set(full_key, self._encode(value), ttl=ttl_sec)
        return True

    def add(self, key: str, value: Any, timeout: int | timedelta | None = None) -> bool:
        """Atomically store ``value`` only when ``key`` does not already exist."""
        full_key = self._prefixed(key)
        should_store, ttl_sec = self._resolve_ttl(timeout)
        if not should_store:
            return not self._store.has(full_key)
        return bool(self._store.add(full_key, self._encode(value), ttl=ttl_sec))

    def has(self, key: str) -> bool:
        """Return ``True`` when ``key`` exists in the cache (including sentinel-wrapped ``None``)."""
        return bool(self._store.has(self._prefixed(key)))

    async def ahas(self, key: str) -> bool:
        """Asynchronously return ``True`` when ``key`` exists in the cache."""
        return bool(await self._async_store.has(self._prefixed(key)))

    def delete(self, key: str) -> bool:
        """Synchronously delete ``key`` from the cache."""
        return bool(self._store.delete(self._prefixed(key)))

    async def adelete(self, key: str) -> bool:
        """Asynchronously delete ``key`` from the cache."""
        return bool(await self._async_store.delete(self._prefixed(key)))

    def get_many(self, *keys: str) -> list[Any]:
        """Synchronously retrieve multiple keys in positional order."""
        if not keys:
            return []
        full_keys = [self._prefixed(k) for k in keys]
        raw_map = self._store.get_many(full_keys)
        return [self._decode(raw_map[fk]) if fk in raw_map else None for fk in full_keys]

    async def aget_many(self, *keys: str) -> list[Any]:
        """Asynchronously retrieve multiple keys in positional order."""
        if not keys:
            return []
        full_keys = [self._prefixed(k) for k in keys]
        raw_map = await self._async_store.get_many(full_keys)
        return [self._decode(raw_map[fk]) if fk in raw_map else None for fk in full_keys]

    def set_many(self, mapping: "Mapping[str, Any]", timeout: int | timedelta | None = None) -> list[str]:
        """Synchronously store multiple key-value pairs in batch and return the keys set."""
        if not mapping:
            return []
        keys_list = list(mapping.keys())
        should_store, ttl_sec = self._resolve_ttl(timeout)
        if not should_store:
            self._store.delete_many([self._prefixed(k) for k in keys_list])
            return keys_list
        self._store.set_many({self._prefixed(k): self._encode(mapping[k]) for k in keys_list}, ttl=ttl_sec)
        return keys_list

    async def aset_many(self, mapping: "Mapping[str, Any]", timeout: int | timedelta | None = None) -> list[str]:
        """Asynchronously store multiple key-value pairs in batch and return the keys set."""
        if not mapping:
            return []
        keys_list = list(mapping.keys())
        should_store, ttl_sec = self._resolve_ttl(timeout)
        if not should_store:
            await self._async_store.delete_many([self._prefixed(k) for k in keys_list])
            return keys_list
        await self._async_store.set_many(
            {self._prefixed(k): self._encode(mapping[k]) for k in keys_list},
            ttl=ttl_sec,
        )
        return keys_list

    def delete_many(self, *keys: str) -> list[str]:
        """Synchronously delete multiple keys in batch and return the list of deleted keys."""
        if not keys:
            return []
        try:
            self._store.delete_many([self._prefixed(k) for k in keys])
        except Exception:
            if not self.ignore_delete_many_errors:
                raise
            return []
        return list(keys)

    async def adelete_many(self, *keys: str) -> list[str]:
        """Asynchronously delete multiple keys in batch and return the list of deleted keys."""
        if not keys:
            return []
        try:
            await self._async_store.delete_many([self._prefixed(k) for k in keys])
        except Exception:
            if not self.ignore_delete_many_errors:
                raise
            return []
        return list(keys)

    def clear(self) -> bool:
        """Clear all entries matching ``key_prefix`` via ``SyncCacheStore.delete_prefix``."""
        self._store.delete_prefix(self._relative_prefix)
        return True

    async def aclear(self) -> bool:
        """Asynchronously clear all entries matching ``key_prefix``."""
        await self._async_store.delete_prefix(self._relative_prefix)
        return True

    def inc(self, key: str, delta: int = 1) -> int | None:
        """Atomically increment integer key by ``delta``."""
        return int(self._store.incr(self._prefixed(key), delta))

    def dec(self, key: str, delta: int = 1) -> int | None:
        """Atomically decrement integer key by ``delta``."""
        return int(self._store.incr(self._prefixed(key), -delta))

    def cached(
        self,
        *,
        timeout: int | None = None,
        key_prefix: str = "view:",
    ) -> "Callable[[Callable[..., Any]], Callable[..., Any]]":
        """Decorator caching synchronous or asynchronous function return values in a single RTT."""
        return _build_cached_decorator(self, timeout=timeout, key_prefix=key_prefix)

    def _prefixed(self, key: str) -> str:
        return f"{self._relative_prefix}{key}"

    def _encode(self, value: Any) -> bytes:
        return encode_framed_value(
            value,
            self._serializer,
            prefixes=FLASK_CACHE_PREFIXES,
            allow_none_sentinel=True,
            response_encoder=_encode_response_payload,
        )

    def _decode(self, raw: bytes) -> Any:
        return decode_framed_value(
            raw,
            self._serializer,
            prefixes=FLASK_CACHE_PREFIXES,
            response_decoder=_decode_response_payload,
        )

    def _resolve_ttl(self, timeout: int | float | timedelta | None) -> tuple[bool, float | None]:
        return resolve_cache_ttl(timeout, default_timeout=self.default_timeout, zero_means_forever=True)


def _decode_mget_values(raw_values: Any, expected_count: int, serializer: CacheSerializer) -> list[Any]:
    if raw_values is None:
        msg = f"Remote mget returned None for {expected_count} keys"
        raise RuntimeError(msg)
    values = list(raw_values)
    if len(values) != expected_count:
        msg = f"Remote mget returned {len(values)} values for {expected_count} keys"
        raise RuntimeError(msg)
    return [None if raw is None else decode_simple_value(raw, serializer) for raw in values]


def _optional_method(client: Any, name: str) -> Any:
    """Return a callable attribute from ``client`` when present, otherwise ``None``."""
    if client is None:
        return None
    attr = getattr(client, name, None)
    return attr if callable(attr) else None


def _resolve_scan_match_kwarg(scan_fn: Any) -> str:
    """Detect whether a remote ``scan`` method expects ``match`` or ``match_pattern``."""
    try:
        params = inspect.signature(scan_fn).parameters
    except (TypeError, ValueError):
        return "match"
    if "match_pattern" in params and "match" not in params:
        return "match_pattern"
    return "match"


def _resolve_set_many_ttl_kwarg(client: Any) -> str:
    if isinstance(client, (SyncCacheStore, AsyncCacheStore)):
        return "ttl"
    try:
        params = inspect.signature(client.set_many).parameters
    except (TypeError, ValueError):
        return "timeout"
    if "ttl" in params and "timeout" not in params:
        return "ttl"
    return "timeout"


def _call_remote_sync(fn: "Callable[..., Any]", *args: Any, **kwargs: Any) -> Any:
    result = fn(*args, **kwargs)
    if not inspect.isawaitable(result):
        return result
    if inspect.iscoroutine(result):
        return run_coro_sync(result)

    async def _await_result() -> Any:
        return await result

    return run_coro_sync(_await_result())


async def _call_remote_async(fn: "Callable[..., Any]", *args: Any, **kwargs: Any) -> Any:
    res = fn(*args, **kwargs)
    if inspect.isawaitable(res):
        return await res
    return res


def _build_cached_decorator(
    backend: Any,
    *,
    timeout: int | None = None,
    key_prefix: str = "view:",
) -> "Callable[[Callable[..., Any]], Callable[..., Any]]":
    def _decorator(fn: "Callable[..., Any]") -> "Callable[..., Any]":
        if inspect.iscoroutinefunction(fn):

            @functools.wraps(fn)
            async def _async_wrapper(*args: Any, **kwargs: Any) -> Any:
                cache_key = f"{key_prefix}{fn.__qualname__}:{args!r}:{sorted(kwargs.items())!r}"
                hit = await backend.aget(cache_key, default=_MISS)
                if hit is not _MISS:
                    return hit
                val = await fn(*args, **kwargs)
                await backend.aset(cache_key, val, timeout=timeout)
                return val

            return _async_wrapper

        @functools.wraps(fn)
        def _sync_wrapper(*args: Any, **kwargs: Any) -> Any:
            cache_key = f"{key_prefix}{fn.__qualname__}:{args!r}:{sorted(kwargs.items())!r}"
            hit = backend.get(cache_key, default=_MISS)
            if hit is not _MISS:
                return hit
            val = fn(*args, **kwargs)
            backend.set(cache_key, val, timeout=timeout)
            return val

        return _sync_wrapper

    return _decorator


def _is_werkzeug_response(value: Any) -> bool:
    return (
        hasattr(value, "get_data")
        and hasattr(value, "status_code")
        and hasattr(value, "headers")
        and hasattr(value, "mimetype")
    )


def _encode_response_payload(value: Any) -> bytes | None:
    if not _is_werkzeug_response(value):
        return None
    header_pairs = [(str(k), str(v)) for k, v in value.headers.items()]
    body = bytes(value.get_data(as_text=False))
    status_code = int(value.status_code)
    mimetype = str(value.mimetype) if value.mimetype is not None else None
    return encode_msgpack_bytes((status_code, header_pairs, body, mimetype))


def _decode_response_payload(raw: bytes) -> Any:
    status_code, header_pairs, body, mimetype = decode_msgpack(raw)
    flask_mod = import_optional("flask")
    if flask_mod is not None and hasattr(flask_mod, "Response"):
        return flask_mod.Response(body, status=int(status_code), headers=header_pairs, mimetype=mimetype)
    wz_mod = import_optional("werkzeug.wrappers")
    if wz_mod is not None and hasattr(wz_mod, "Response"):
        return wz_mod.Response(body, status=int(status_code), headers=header_pairs, mimetype=mimetype)
    return {"status_code": status_code, "headers": header_pairs, "body": body, "mimetype": mimetype}


def _flatten_keys(keys: "tuple[Iterable[str] | str, ...]") -> list[str]:
    flattened: list[str] = []
    for k in keys:
        if isinstance(k, str):
            flattened.append(k)
        else:
            flattened.extend(k)
    return flattened


if TYPE_CHECKING:

    class FlaskCachingBackend(_FlaskCachingBackendImpl, BaseCache):
        """Drop-in ``CACHE_TYPE`` backend class compatible with ``Flask-Caching``."""


__getattr__, __dir__ = make_host_binder(
    __name__,
    {
        "FlaskCachingBackend": HostBindingSpec(
            impl_cls=_FlaskCachingBackendImpl,
            host_module="flask_caching.backends.base",
            host_attr="BaseCache",
            package="flask-caching",
        ),
    },
    exports=__all__,
)
