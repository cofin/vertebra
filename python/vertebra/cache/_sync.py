"""Synchronous framework-neutral cache store across memory, SHM, Valkey, Redis, object storage, and SQL."""

import collections
import logging
import threading
import time
import weakref
from typing import TYPE_CHECKING, Any, Final, Self, cast

from vertebra.cache import keys as cache_keys
from vertebra.cache._memory import MemoryState, SyncMemoryBackend
from vertebra.utils.module_loader import ensure_module, import_optional

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping, Sequence

    from vertebra._vertebra import LeaseBroker
    from vertebra.cache._memory import CacheStats
    from vertebra.cache.backends import SyncCacheBackend
    from vertebra.db.adapters.redis import SyncRedisDriver
    from vertebra.db.adapters.valkey import SyncValkeyDriver
    from vertebra.storage import SyncObjectStore

__all__ = ("SyncCacheStore",)


def _load_sql_mod() -> Any:
    mod = import_optional("vertebra.cache._sql")
    if mod is None:
        raise ImportError("Failed to import vertebra.cache._sql")
    return mod


def _load_backends_mod() -> Any:
    mod = import_optional("vertebra.cache.backends")
    if mod is None:
        raise ImportError("Failed to import vertebra.cache.backends")
    return mod


def _load_shared_cache_cls() -> Any:
    mod = import_optional("vertebra._vertebra")
    if mod is None:
        raise ImportError("Failed to import vertebra._vertebra")
    return mod.SharedCache


def _import_required_backend(native_module: str, package: str, extra: str, module_name: str) -> Any:
    ensure_module(native_module, package=package, extra=extra)
    mod = import_optional(module_name)
    if mod is None:
        raise ImportError(f"Failed to import {module_name}")
    return mod


class BaseCacheStore:
    """Shared cache metadata and initialization logic."""

    __slots__ = (
        "__weakref__",
        "_arena_bytes",
        "_broker",
        "_capacity",
        "_clock",
        "_default_ttl",
        "_key_prefix",
        "_l1",
        "_l1_url",
        "_max_value_bytes",
        "_ns_dir",
        "_pending_shm_invalidations",
        "_raw_clock",
        "_scheme",
        "_shm",
        "_shm_arena_bytes",
        "_shm_max_value_bytes",
        "_shm_name",
        "_shm_ns_prefix",
        "_state",
        "_url",
    )

    _l1: Any

    @property
    def key_prefix(self) -> str:
        """Return the validated prefix this store prepends to every logical key."""
        return self._key_prefix

    @property
    def scheme(self) -> str:
        """Return the URL scheme of the backing tier, such as ``memory`` or ``redis``."""
        return self._scheme

    def invalidate_l1(self, keys: "Iterable[str | bytes]") -> None:
        """Evict logical or driver-prefixed keys from local memory."""
        state = self._l1._state if self._l1 is not None else self._state
        if state is not None:
            for key in keys:
                text = key.decode() if isinstance(key, bytes) else key
                state.delete(text.removeprefix(self._key_prefix))

    def _init_common(
        self,
        *,
        url: str,
        l1_url: str | None,
        capacity: int,
        default_ttl: float | None,
        key_prefix: str,
        clock: "Callable[[], float] | None",
        max_value_bytes: int | None = None,
        arena_bytes: int | None = None,
        broker: "LeaseBroker | None" = None,
        shared_state: MemoryState | None = None,
        l1_store: Any = None,
        min_capacity: int = 1,
    ) -> tuple[str, str]:
        if type(capacity) is not int or capacity < min_capacity:
            raise ValueError(f"capacity must be >= {min_capacity}, got {capacity}")
        scheme = cache_keys.parse_url_scheme(url)
        if l1_url is not None and cache_keys.parse_url_scheme(l1_url) == "shm":
            _, l1_params = cache_keys.parse_shm_url(l1_url)
            cache_keys.validate_shm_config(
                max_value_bytes=max_value_bytes if max_value_bytes is not None else l1_params.get("max_value_bytes"),
                arena_bytes=arena_bytes if arena_bytes is not None else l1_params.get("arena_bytes"),
                capacity=l1_params.get("capacity", capacity),
            )
        if scheme != "shm" and (max_value_bytes is not None or arena_bytes is not None):
            if max_value_bytes is not None:
                cache_keys.validate_shm_config(
                    max_value_bytes=max_value_bytes, arena_bytes=arena_bytes, capacity=capacity
                )
            elif (
                isinstance(arena_bytes, bool)
                or arena_bytes is None
                or arena_bytes < 0
                or arena_bytes > cache_keys._SHM_MAX_ARENA_BYTES
            ):
                raise ValueError(f"arena_bytes must be between 0 and {cache_keys._SHM_MAX_ARENA_BYTES}")
        validated_prefix = cache_keys.validate_key_prefix(key_prefix)
        self._url = url
        self._l1_url = l1_url
        self._scheme = scheme
        self._capacity = capacity
        self._default_ttl = default_ttl
        self._key_prefix = validated_prefix
        self._max_value_bytes = max_value_bytes
        self._arena_bytes = arena_bytes
        self._raw_clock = clock
        default_clock = (
            time.time if (scheme in cache_keys._OBJECT_SCHEMES or scheme in cache_keys._SQL_SCHEMES) else time.monotonic
        )
        self._clock: Callable[[], float] = clock if clock is not None else default_clock
        self._state: MemoryState | None = None
        self._shm: Any = None
        self._broker: Any = None
        self._pending_shm_invalidations: collections.deque[bytes] = collections.deque()
        self._shm_name: str | None = None
        self._shm_max_value_bytes = cache_keys._SHM_DEFAULT_MAX_VALUE_BYTES
        self._shm_arena_bytes = 0
        self._shm_ns_prefix = cache_keys._shm_namespace_prefix(validated_prefix)
        self._ns_dir = cache_keys.object_store_ns_dir(validated_prefix)
        self._l1 = l1_store
        if scheme == "memory":
            self._state = (
                shared_state if shared_state is not None else MemoryState(capacity=capacity, clock=self._clock)
            )
        elif scheme == "shm":
            segment, shm_params = cache_keys.parse_shm_url(url)
            effective_capacity = shm_params.get("capacity", capacity)
            req_max_value = max_value_bytes if max_value_bytes is not None else shm_params.get("max_value_bytes")
            req_arena = arena_bytes if arena_bytes is not None else shm_params.get("arena_bytes")
            resolved_max_value, resolved_arena = cache_keys.validate_shm_config(
                max_value_bytes=req_max_value, arena_bytes=req_arena, capacity=effective_capacity
            )
            if effective_capacity > cache_keys._SHM_MAX_CAPACITY:
                raise ValueError(f"capacity must be between 1 and {cache_keys._SHM_MAX_CAPACITY} for shm:// stores")
            self._capacity = effective_capacity
            self._shm_name = segment
            self._shm = _load_shared_cache_cls()(
                segment,
                capacity_bytes=max(65536, effective_capacity * 1024),
                max_entries=effective_capacity,
                max_value_bytes=resolved_max_value,
                arena_bytes=resolved_arena,
            )
            self._shm_max_value_bytes = self._shm.max_value_bytes
            self._shm_arena_bytes = self._shm.arena_bytes
            if broker is not None:
                self._broker = broker
            else:
                registry_mod = import_optional("vertebra.db.registry")
                self._broker = registry_mod.DatabaseRegistry.default_broker() if registry_mod is not None else None
            if req_max_value is not None and self._shm_max_value_bytes < resolved_max_value:
                _logger.warning(
                    "shm cache segment %r already exists with max_value_bytes=%d; the requested %d "
                    "does not apply and larger values are not stored",
                    segment,
                    self._shm_max_value_bytes,
                    resolved_max_value,
                )
        return scheme, validated_prefix

    @classmethod
    def _from_sql_driver_common(
        cls,
        driver: Any,
        *,
        l1_url: str | None,
        table: str,
        capacity: int,
        default_ttl: float | None,
        key_prefix: str,
        clock: "Callable[[], float] | None",
        backend_cls: type[Any],
    ) -> Self:
        raw_dialect = getattr(driver, "dialect", None)
        if not isinstance(raw_dialect, str):
            raise ValueError("SQL driver must expose a string 'dialect' attribute")
        dialect = _load_sql_mod().get_sql_dialect(raw_dialect)
        validated_table = cache_keys._validate_sql_table(table)
        instance = cls.__new__(cls)
        _, validated_prefix = instance._init_common(
            url=f"{dialect.name}://from-driver?table={validated_table}",
            l1_url=l1_url,
            capacity=capacity,
            default_ttl=default_ttl,
            key_prefix=key_prefix,
            clock=clock,
        )
        instance._bind_backend(
            backend_cls(
                driver,
                dialect=dialect,
                table=validated_table,
                key_prefix=validated_prefix,
                default_ttl=default_ttl,
                capacity=capacity,
                clock=instance._clock,
            )
        )
        if l1_url is not None:
            store_cls: Any = cls
            instance._l1 = store_cls(
                l1_url, capacity=capacity, default_ttl=default_ttl, key_prefix=validated_prefix, _clock=clock
            )
        return instance

    def _effective_ttl(self, ttl: float | None) -> float | None:
        return self._default_ttl if ttl is None else ttl

    def _driver_key(self, key: str) -> str:
        return f"{self._key_prefix}{key}"

    def _should_evict_l1(self, value: bytes, effective_ttl: float | None = None) -> bool:
        return (effective_ttl is not None and effective_ttl <= 0) or (
            self._l1._scheme == "shm" and len(value) > self._l1._shm_max_value_bytes
        )

    def _register_shm_invalidation_listener(self) -> None:
        if self._shm is None or self._l1 is None or self._shm_name is None:
            return
        listener_key = (self._shm_name, self._key_prefix)
        with _SHM_FANOUT_LOCK:
            bucket = _SHM_LISTENERS.setdefault(listener_key, [])
            alive: list[weakref.ref[BaseCacheStore]] = []
            already_registered = False
            for ref in bucket:
                target = ref()
                if target is None:
                    continue
                if target is self:
                    already_registered = True
                alive.append(ref)
            if not already_registered:
                alive.append(weakref.ref(self))
            _SHM_LISTENERS[listener_key] = alive

    def _unregister_shm_invalidation_listener(self) -> None:
        if self._shm_name is None:
            self._pending_shm_invalidations.clear()
            return
        listener_key = (self._shm_name, self._key_prefix)
        with _SHM_FANOUT_LOCK:
            self._pending_shm_invalidations.clear()
            bucket = _SHM_LISTENERS.get(listener_key)
            if bucket is None:
                return
            alive = [ref for ref in bucket if (target := ref()) is not None and target is not self]
            if alive:
                _SHM_LISTENERS[listener_key] = alive
            else:
                _SHM_LISTENERS.pop(listener_key, None)

    def _evict_l1_clear(self) -> None:
        if self._l1 is None:
            return
        if self._l1._state is not None:
            self._l1._state.clear()
        elif isinstance(self._l1, SyncCacheStore):
            self._l1.clear()

    def _evict_l1_prefix(self, prefix: str) -> None:
        if self._l1 is None:
            return
        if self._l1._state is not None:
            self._l1._state.delete_prefix(prefix)
        elif isinstance(self._l1, SyncCacheStore):
            self._l1.delete_prefix(prefix)

    def _evict_l1_key(self, key: str) -> bool:
        if self._l1 is None:
            return False
        if self._l1._state is not None:
            return bool(self._l1._state.delete(key))
        if isinstance(self._l1, SyncCacheStore):
            return self._l1.delete(key)
        return False

    def _evict_l1_hashed_key(self, shm_key: bytes) -> None:
        if self._l1 is None or self._l1._state is None:
            return
        state = self._l1._state
        with state.lock:
            for k in [k for k in state.entries if cache_keys.encode_shm_key(self._key_prefix, k) == shm_key]:
                del state.entries[k]

    def _incr_existing_memory_with_local_l1(self, state: MemoryState, key: str, delta: int) -> tuple[bool, int | None]:
        """Atomically increment ``state`` and update a memory or SHM L1 tier inside ``state.lock``."""
        l1 = self._l1
        raw_l1_state = l1._state
        mem_l1: MemoryState | None = raw_l1_state if raw_l1_state is not None and raw_l1_state is not state else None
        l1_backend = l1._backend
        shm_l1 = (
            l1_backend if mem_l1 is None and isinstance(l1_backend, _load_backends_mod().BaseSharedBackend) else None
        )
        if mem_l1 is None and shm_l1 is None:
            return False, None
        with state.lock:
            hit = state._incr_existing_locked(key, delta)
            if hit is None:
                if mem_l1 is not None:
                    mem_l1.delete(key)
                elif shm_l1 is not None:
                    shm_l1._delete_sync(key)
                return True, None
            new_val, expires_at, now = hit
            remaining_ttl = (
                max(0.0, expires_at - (self._clock() if now is None else now)) if expires_at is not None else None
            )
            encoded = str(new_val).encode("utf-8")
            effective_l1_ttl = l1._effective_ttl(remaining_ttl)
            if self._should_evict_l1(encoded, effective_l1_ttl):
                if mem_l1 is not None:
                    mem_l1.delete(key)
                elif shm_l1 is not None:
                    shm_l1._delete_sync(key)
            elif mem_l1 is not None:
                mem_l1.set(key, encoded, effective_l1_ttl)
            elif shm_l1 is not None:
                shm_l1._set_sync(key, encoded, effective_l1_ttl)
            return True, new_val

    def _sync_shm_invalidations(self) -> None:
        """Drain SHM invalidation frames and evict matching local L1 entries."""
        if self._l1 is None or self._shm is None:
            return
        backend: Any = getattr(self, "_backend", None)
        drain_fn = (
            backend.drain_invalidations
            if backend is not None and isinstance(backend, _load_backends_mod().BaseSharedBackend)
            else self._shm.drain_invalidations
        )
        with _SHM_FANOUT_LOCK:
            frames = list(self._pending_shm_invalidations)
            self._pending_shm_invalidations.clear()
            overflowed = any(not frame for frame in frames)
            if overflowed:
                frames = [b""]
            while True:
                batch = drain_fn()
                if not batch:
                    break
                _fanout_shm_frames_locked(self, batch)
                if not overflowed:
                    if any(not frame for frame in batch) or len(frames) + len(batch) > _MAX_PENDING_SHM_INVALIDATIONS:
                        overflowed = True
                        frames = [b""]
                    else:
                        frames.extend(batch)
        if not frames:
            return
        for frame in frames:
            if not frame:
                self._evict_l1_clear()
                continue
            if frame.startswith(b"\xff"):
                raw_prefix = frame[1:]
                if self._shm_ns_prefix.startswith(raw_prefix):
                    self._evict_l1_clear()
                elif raw_prefix.startswith(self._shm_ns_prefix):
                    logical_prefix = raw_prefix[len(self._shm_ns_prefix) :].decode("utf-8", errors="ignore")
                    self._evict_l1_prefix(logical_prefix)
                continue
            if frame.startswith(self._shm_ns_prefix):
                logical_key = frame[len(self._shm_ns_prefix) :].decode("utf-8", errors="ignore")
                if not self._evict_l1_key(logical_key) and len(frame) == cache_keys._SHM_MAX_KEY_BYTES:
                    self._evict_l1_hashed_key(frame)

    def _init_store(
        self,
        *,
        url: str,
        l1_url: str | None,
        capacity: int,
        default_ttl: float | None,
        key_prefix: str,
        max_value_bytes: int | None,
        arena_bytes: int | None,
        broker: "LeaseBroker | None",
        clock: "Callable[[], float] | None",
        shared_state: MemoryState | None = None,
        l1_store: Any = None,
    ) -> None:
        scheme, validated_prefix = self._init_common(
            url=url,
            l1_url=l1_url,
            capacity=capacity,
            default_ttl=default_ttl,
            key_prefix=key_prefix,
            clock=clock,
            max_value_bytes=max_value_bytes,
            arena_bytes=arena_bytes,
            broker=broker,
            shared_state=shared_state,
            l1_store=l1_store,
        )
        backend = self._build_backend(scheme=scheme, url=url)
        if scheme == "shm" and self._broker is not None and isinstance(backend, _load_backends_mod().BaseSharedBackend):
            backend.attach_lease_table(self._broker)
        self._bind_backend(backend)
        if l1_url is not None and self._l1 is None:
            store_cls: Any = type(self)
            self._l1 = store_cls(
                l1_url,
                capacity=capacity,
                default_ttl=default_ttl,
                key_prefix=validated_prefix,
                max_value_bytes=max_value_bytes,
                arena_bytes=arena_bytes,
                broker=broker,
                _clock=clock,
            )
        self._register_shm_invalidation_listener()

    def _build_backend_for(
        self,
        *,
        scheme: str,
        url: str,
        memory_cls: type[Any],
        shared_cls: type[Any],
        resp_cls: type[Any],
        object_cls: type[Any],
        sql_cls: type[Any],
        is_async: bool,
    ) -> Any:
        if scheme == "memory":
            if self._state is None:
                raise RuntimeError("Memory cache state is not initialized")
            return memory_cls(self._state, default_ttl=self._default_ttl, clock=self._clock)
        if scheme == "shm":
            if self._shm is None:
                raise RuntimeError("SHM cache handle is not initialized")
            return shared_cls(
                self._shm,
                key_prefix=self._key_prefix,
                ns_prefix=self._shm_ns_prefix,
                max_value_bytes=self._shm_max_value_bytes,
                default_ttl=self._default_ttl,
                capacity=self._capacity,
            )
        if scheme in cache_keys._VALKEY_SCHEMES:
            mod = _import_required_backend(
                "vertebra.db.adapters.valkey._native", "vertebra-core[valkey]", "valkey", "vertebra.db.adapters.valkey"
            )
            driver = (mod.AsyncValkeyDriver if is_async else mod.SyncValkeyDriver)(mod.ValkeyConfig(url=url))
            kwargs: dict[str, Any] = {
                "key_prefix": self._key_prefix,
                "default_ttl": self._default_ttl,
                "capacity": self._capacity,
            }
            if is_async:
                kwargs["is_valkey"] = True
            return resp_cls(driver, **kwargs)
        if scheme in cache_keys._REDIS_SCHEMES:
            mod = _import_required_backend(
                "vertebra.db.adapters.redis._native", "vertebra-core[redis]", "redis", "vertebra.db.adapters.redis"
            )
            driver = (mod.AsyncRedisDriver if is_async else mod.SyncRedisDriver)(mod.RedisConfig(url=url))
            kwargs = {
                "key_prefix": self._key_prefix,
                "default_ttl": self._default_ttl,
                "capacity": self._capacity,
            }
            if is_async:
                kwargs["is_valkey"] = False
            return resp_cls(driver, **kwargs)
        if scheme in cache_keys._OBJECT_SCHEMES:
            mod = _import_required_backend(
                "vertebra.storage._native", "vertebra-core[storage]", "storage", "vertebra.storage"
            )
            store = (mod.AsyncObjectStore if is_async else mod.SyncObjectStore)(url)
            return object_cls(
                store, ns_dir=self._ns_dir, default_ttl=self._default_ttl, capacity=self._capacity, clock=self._clock
            )
        if scheme in cache_keys._SQL_SCHEMES:
            driver, dialect, table = _load_sql_mod().open_sql_driver(scheme, url, is_async=is_async)
            return sql_cls(
                driver,
                dialect=dialect,
                table=table,
                key_prefix=self._key_prefix,
                default_ttl=self._default_ttl,
                capacity=self._capacity,
                clock=self._clock,
            )
        raise ValueError(f"Unsupported cache URL scheme: {scheme!r}")

    def _build_backend(self, *, scheme: str, url: str) -> Any:
        raise NotImplementedError

    def _bind_backend(self, backend: Any) -> None:
        raise NotImplementedError


class SyncCacheStore(BaseCacheStore):
    """Framework-neutral synchronous cache store supporting memory, SHM, Valkey, Redis, object storage, and SQL."""

    __slots__ = ("_backend", "_get", "_set")

    _backend: "SyncCacheBackend"
    _get: "Callable[[str], bytes | None]"
    _set: "Callable[[str, bytes, float | None], None]"
    _l1: "SyncCacheStore | None"

    def __init__(
        self,
        url: str = "memory://",
        *,
        l1_url: str | None = None,
        capacity: int = 2048,
        default_ttl: float | None = None,
        key_prefix: str = "vtb:cache:",
        max_value_bytes: int | None = None,
        arena_bytes: int | None = None,
        broker: "LeaseBroker | None" = None,
        _clock: "Callable[[], float] | None" = None,
    ) -> None:
        """Initialize a synchronous cache store for the configured backend URL and optional L1 tier.

        Args:
            url: Backend URL (``memory://``, ``shm://``, ``valkey(s)://``, ``redis(s)://``,
                ``s3://``, ``gs://``, ``az://``, ``r2://``, ``oci://``, ``file://``,
                ``sqlite(3)://``, ``postgres(ql)://``, ``mysql://``, ``mariadb://``, ``mssql://``,
                ``oracle://``, or ``duckdb://``). A ``shm://`` URL accepts ``capacity``,
                ``max_value_bytes``, and ``arena_bytes`` query values; a ``capacity`` query value
                replaces the ``capacity`` argument. A SQL URL accepts a ``table`` query parameter.
            l1_url: Optional L1 cache URL paired with an L2 backend (including ``memory://``).
            capacity: Maximum entry capacity (at least 1, at most 1,048,576 for ``shm://``).
            default_ttl: Default TTL in seconds applied when per-call ``ttl`` is omitted.
            key_prefix: Non-empty namespace prefix without glob wildcards.
            max_value_bytes: Largest value a ``shm://`` store accepts, in bytes (default 65,536, at
                most 4 MiB). Larger values are not stored. Replaces a ``max_value_bytes`` query
                value. When the segment already exists its creator's limit applies, and a warning
                is logged if that limit is smaller than the one requested here.
            arena_bytes: Size of the ``shm://`` overflow ring that holds values over 856 bytes
                (default 4 MiB when ``max_value_bytes > 856``). Replaces an ``arena_bytes`` query
                value. The ring keeps the most recent large values: once it wraps, the oldest are
                dropped whatever their TTL, so it holds about ``arena_bytes / value size`` large
                values regardless of ``capacity``. The segment occupies about
                ``capacity * 1 KiB + arena_bytes`` of shared memory from creation.
            broker: Optional ``LeaseBroker`` used for cross-handle ``shm://`` invalidation
                channels (defaults to ``DatabaseRegistry.default_broker()`` for ``shm://``).
            _clock: Optional injectable clock callable returning seconds as ``float``.

        Raises:
            ValueError: When ``url``, ``l1_url``, ``capacity``, ``key_prefix``, or SHM size bounds are invalid.
            MissingDependencyError: When required optional native modules are unavailable.
        """
        self._init_store(
            url=url,
            l1_url=l1_url,
            capacity=capacity,
            default_ttl=default_ttl,
            key_prefix=key_prefix,
            max_value_bytes=max_value_bytes,
            arena_bytes=arena_bytes,
            broker=broker,
            clock=_clock,
        )

    @classmethod
    def from_sql_driver(
        cls,
        driver: Any,
        *,
        l1_url: str | None = None,
        table: str = cache_keys._DEFAULT_SQL_TABLE,
        capacity: int = 2048,
        default_ttl: float | None = None,
        key_prefix: str = "vtb:cache:",
        _clock: "Callable[[], float] | None" = None,
    ) -> Self:
        """Create a ``SyncCacheStore`` backed by an existing synchronous ``vertebra.db`` SQL driver."""
        return cls._from_sql_driver_common(
            driver,
            l1_url=l1_url,
            table=table,
            capacity=capacity,
            default_ttl=default_ttl,
            key_prefix=key_prefix,
            clock=_clock,
            backend_cls=_load_sql_mod().SyncSqlBackend,
        )

    def get(self, key: str) -> bytes | None:
        """Retrieve cached bytes for ``key`` or return ``None`` on miss or expiration."""
        if self._l1 is None:
            return self._get(key)
        self._sync_shm_invalidations()
        l1_val = self._l1.get(key)
        if l1_val is not None:
            self._backend.record_hit()
            return l1_val
        hit = self._backend.get_with_ttl(key)
        if hit is None:
            return None
        value, remaining_ttl = hit
        if not self._should_evict_l1(value, remaining_ttl):
            self._l1.set(key, value, ttl=remaining_ttl)
        return value

    def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
        """Store ``value`` under ``key`` with an optional TTL in seconds."""
        effective_ttl = self._default_ttl if ttl is None else ttl
        if self._l1 is None:
            if self._state is None and effective_ttl is not None and effective_ttl <= 0:
                self.delete(key)
                return
            self._set(key, value, effective_ttl)
            return
        if effective_ttl is not None and effective_ttl <= 0:
            self.delete(key)
            return
        self._set(key, value, effective_ttl)
        if self._should_evict_l1(value):
            self._l1.delete(key)
        else:
            self._l1.set(key, value, ttl=ttl)

    def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        """Store ``value`` only if ``key`` is absent or expired, returning True when inserted."""
        effective_ttl = self._effective_ttl(ttl)
        added = self._backend.add(key, value, effective_ttl)
        if added and self._l1 is not None:
            if self._should_evict_l1(value, effective_ttl):
                self._l1.delete(key)
            else:
                self._l1.set(key, value, ttl=ttl)
        return added

    def delete(self, key: str) -> bool:
        """Delete ``key`` from L2 and L1, returning True if a live entry was removed."""
        removed_l2 = self._backend.delete(key)
        removed_l1 = self._l1.delete(key) if self._l1 is not None else False
        return removed_l2 or removed_l1

    def has(self, key: str) -> bool:
        """Return True if ``key`` exists and has not expired."""
        if self._l1 is not None:
            self._sync_shm_invalidations()
            if self._l1.has(key):
                return True
        return self._backend.has(key)

    def touch(self, key: str, *, ttl: float | None = None) -> bool:
        """Refresh the expiration timestamp for ``key``, returning True if a live key existed."""
        effective_ttl = self._effective_ttl(ttl)
        touched = self._backend.touch(key, effective_ttl)
        if self._l1 is not None:
            if touched:
                self._l1.touch(key, ttl=ttl)
            else:
                self._l1.delete(key)
        return touched

    def incr(self, key: str, delta: int = 1) -> int:
        """Increment an integer value stored at ``key`` or initialize missing keys to ``delta``."""
        new_val, remaining_ttl = self._backend.incr(key, delta)
        if self._l1 is not None:
            encoded = str(new_val).encode("utf-8")
            if self._should_evict_l1(encoded, remaining_ttl):
                self._l1.delete(key)
            else:
                self._l1.set(key, encoded, ttl=remaining_ttl)
        return new_val

    def incr_existing(self, key: str, delta: int = 1) -> int | None:
        """Atomically increment an existing live integer value at ``key``, returning ``None`` when absent.

        Preserves the entry's existing TTL and never creates missing or expired keys.
        When ``delta`` is ``0``, checks existence, expiry, and integer validity and returns
        the current value or ``None``.

        Raises:
            ValueError: When the stored value is not a valid ASCII integer.
        """
        if self._l1 is None:
            hit = self._backend.incr_existing(key, delta)
            return None if hit is None else hit[0]
        backend = self._backend
        if type(backend) is SyncMemoryBackend:
            handled, value = self._incr_existing_memory_with_local_l1(backend._state, key, delta)
            if handled:
                return value
        hit = backend.incr_existing(key, delta)
        if hit is None:
            self._l1.delete(key)
            return None
        new_val, remaining_ttl = hit
        encoded = str(new_val).encode("utf-8")
        if self._should_evict_l1(encoded, remaining_ttl):
            self._l1.delete(key)
        else:
            self._l1.set(key, encoded, ttl=remaining_ttl)
        return new_val

    def get_many(self, keys: "Sequence[str]") -> dict[str, bytes]:
        """Retrieve all live entries among ``keys`` as a key-to-bytes dictionary.

        A Valkey or Redis store without an L1 tier sends every ``GET`` in one
        pipelined round trip.

        Raises:
            Exception: The error a ``GET`` reply carries.
        """
        if self._l1 is None:
            return self._backend.get_many(keys)
        self._sync_shm_invalidations()
        return {key: val for key in keys if (val := self.get(key)) is not None}

    def set_many(self, entries: "Mapping[str, bytes]", *, ttl: float | None = None) -> None:
        """Store multiple ``key -> value`` pairs with an optional shared TTL."""
        for key, value in entries.items():
            self.set(key, value, ttl=ttl)

    def delete_many(self, keys: "Sequence[str]") -> int:
        """Delete all ``keys`` from the cache and return the count of live keys removed."""
        unique_keys = list(dict.fromkeys(keys))
        if not unique_keys:
            return 0
        if self._l1 is None:
            return self._backend.delete_many(unique_keys)
        return sum(1 for key in unique_keys if self.delete(key))

    def delete_prefix(self, prefix: str) -> int:
        """Delete all keys matching ``key_prefix + prefix`` and return the count removed."""
        removed = self._backend.delete_prefix(prefix)
        if self._l1 is not None:
            self._l1.delete_prefix(prefix)
        return removed

    def clear(self) -> None:
        """Clear all keys within this store's ``key_prefix`` namespace."""
        self._backend.clear()
        if self._l1 is not None:
            self._l1.clear()

    def append_capped(
        self, key: str, value: bytes, *, maxlen: int, ttl: float | None = None, channel: str | None = None
    ) -> int:
        r"""Append ``value`` to the bounded log at ``key`` in one atomic step.

        The log keeps its newest ``maxlen`` entries and its TTL is refreshed. Redis
        and Valkey run one Lua script that also publishes ``"{seq}\\n" + value`` to
        ``channel`` when it is set. Object stores claim each sequence with a
        conditional create, so concurrent writers never share one. Capped calls
        bypass the L1 tier.

        Args:
            key: Log key.
            value: Entry bytes.
            maxlen: Entries retained.
            ttl: Log expiry in seconds; ``None`` uses the store default.
            channel: Relay channel used verbatim; ignored by memory and object stores.

        Returns:
            The 1-based sequence of the new entry, or ``0`` when the TTL is not positive.

        Raises:
            ValueError: If ``maxlen`` is less than ``1`` or the store is ``shm://``.
        """
        if maxlen < 1:
            raise ValueError("maxlen must be at least 1")
        return self._backend.append_capped(
            key, value, maxlen=maxlen, effective_ttl=self._effective_ttl(ttl), channel=channel
        )

    def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Return the last sequence of the log at ``key`` and its retained entries, oldest first.

        A missing log returns ``(0, [])``. The first retained sequence is
        ``last_seq - len(entries) + 1``.

        Raises:
            ValueError: If the store is ``shm://``.
        """
        return self._backend.read_capped(key)

    def delete_capped(self, key: str) -> bool:
        """Delete the log at ``key`` and its sequence, returning whether the log existed.

        Raises:
            ValueError: If the store is ``shm://``.
        """
        return self._backend.delete_capped(key)

    def stats(self) -> "CacheStats":
        """Return a snapshot of hit, miss, eviction, expiration, size, and capacity metrics."""
        return self._backend.stats()

    def close(self) -> None:
        """Release underlying backend connections or shared-memory handles."""
        self._unregister_shm_invalidation_listener()
        if self._l1 is not None:
            self._l1.close()
        self._backend.close()

    @property
    def sql_driver(self) -> Any:
        """Return the configured synchronous SQL database driver, if any."""
        if self._scheme not in cache_keys._SQL_SCHEMES:
            return None
        backend: Any = self._backend
        return backend.driver if isinstance(backend, _load_sql_mod().SyncSqlBackend) else None

    @property
    def _driver(self) -> "SyncValkeyDriver | SyncRedisDriver | None":
        if self._scheme not in cache_keys._VALKEY_SCHEMES and self._scheme not in cache_keys._REDIS_SCHEMES:
            return None
        backend: Any = self._backend
        return backend.driver if isinstance(backend, _load_backends_mod().SyncRespBackend) else None

    @_driver.setter
    def _driver(self, value: "SyncValkeyDriver | SyncRedisDriver | None") -> None:
        if value is not None:
            self._bind_backend(
                _load_backends_mod().SyncRespBackend(
                    value, key_prefix=self._key_prefix, default_ttl=self._default_ttl, capacity=self._capacity
                )
            )

    @property
    def _store(self) -> "SyncObjectStore | None":
        if self._scheme not in cache_keys._OBJECT_SCHEMES:
            return None
        backend: Any = self._backend
        return backend.store if isinstance(backend, _load_backends_mod().SyncObjectBackend) else None

    @_store.setter
    def _store(self, value: "SyncObjectStore | None") -> None:
        if value is None:
            return
        object_cls = _load_backends_mod().SyncObjectBackend
        backend: Any = self._backend
        if isinstance(backend, object_cls):
            backend.replace_store(value)
            return
        self._bind_backend(
            object_cls(
                value, ns_dir=self._ns_dir, default_ttl=self._default_ttl, capacity=self._capacity, clock=self._clock
            )
        )

    def _build_backend(self, *, scheme: str, url: str) -> "SyncCacheBackend":
        if scheme == "memory":
            if self._state is None:
                raise RuntimeError("Memory cache state is not initialized")
            return SyncMemoryBackend(self._state, default_ttl=self._default_ttl, clock=self._clock)
        backends_mod = _load_backends_mod()
        sql_mod = _load_sql_mod() if scheme in cache_keys._SQL_SCHEMES else None
        return cast(
            "SyncCacheBackend",
            self._build_backend_for(
                scheme=scheme,
                url=url,
                memory_cls=SyncMemoryBackend,
                shared_cls=backends_mod.SyncSharedBackend,
                resp_cls=backends_mod.SyncRespBackend,
                object_cls=backends_mod.SyncObjectBackend,
                sql_cls=sql_mod.SyncSqlBackend if sql_mod is not None else object,
                is_async=False,
            ),
        )

    def _bind_backend(self, backend: "SyncCacheBackend") -> None:
        self._backend = backend
        self._get = backend.get
        self._set = backend._state.set if type(backend) is SyncMemoryBackend else backend.set


_logger = logging.getLogger(__name__)
_SHM_FANOUT_LOCK = threading.Lock()
_SHM_LISTENERS: dict[tuple[str, str], list[weakref.ref[BaseCacheStore]]] = {}
_MAX_PENDING_SHM_INVALIDATIONS: Final[int] = 4096


def _enqueue_pending_shm_frames(queue: collections.deque[bytes], frames: "Sequence[bytes]") -> None:
    if not frames or (len(queue) == 1 and not queue[0]):
        return
    if len(queue) + len(frames) > _MAX_PENDING_SHM_INVALIDATIONS or any(not frame for frame in frames):
        queue.clear()
        queue.append(b"")
        return
    queue.extend(frames)


def _fanout_shm_frames_locked(source: BaseCacheStore, frames: list[bytes]) -> None:
    empty_keys: list[tuple[str, str]] = []
    for key, bucket in _SHM_LISTENERS.items():
        alive: list[weakref.ref[BaseCacheStore]] = []
        for ref in bucket:
            target = ref()
            if target is None:
                continue
            alive.append(ref)
            if target is not source and target._broker is source._broker and target._shm_name == source._shm_name:
                _enqueue_pending_shm_frames(target._pending_shm_invalidations, frames)
        if alive:
            _SHM_LISTENERS[key] = alive
        else:
            empty_keys.append(key)
    for key in empty_keys:
        _SHM_LISTENERS.pop(key, None)
