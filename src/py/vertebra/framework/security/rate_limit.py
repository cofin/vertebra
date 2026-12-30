"""Native Rust token-bucket rate limit guard, trusted-proxy client keys, and shared async RateLimitStore backends."""

import contextlib
import hashlib
import heapq
import hmac
import inspect
import ipaddress
import math
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Sequence
from ipaddress import IPv4Address, IPv4Network, IPv6Address, IPv6Network
from typing import TYPE_CHECKING, Any, Final, Protocol, runtime_checkable

from vertebra import _vertebra
from vertebra.cache import AsyncCacheStore
from vertebra.framework.security.operations import RateLimitDecision, _KeyedAsyncLocks
from vertebra.framework.security.revocation import _AMORTIZED_PRUNE_LIMIT, _ExpiryHeap
from vertebra.framework.security.surface import _forwarded_hop
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import run_sync
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra._vertebra import Request
    from vertebra.framework.security.config import RateLimitConfig
    from vertebra.framework.stores import KeyValueStoreProtocol

__all__ = (
    "CacheRateLimitStore",
    "KVRateLimitStore",
    "MemoryRateLimitStore",
    "RateLimitGuard",
    "RateLimitStore",
    "RedisRateLimitStore",
    "SQLSpecRateLimitStore",
    "ValkeyRateLimitStore",
    "composite_rate_limit_key",
    "forwarded_client_key",
    "resolve_rate_limit_store",
    "trusted_client_key",
)

type IPNetwork = IPv4Network | IPv6Network


class RateLimitGuard:
    """Framework-neutral token-bucket rate limit guard backed by Rust ``_vertebra.RateLimiter``."""

    __slots__ = ("_capacity", "_max_keys", "_native", "_refill_rate")

    def __init__(
        self,
        capacity: int = 100,
        refill_rate: float = 10.0,
        *,
        max_keys: int = 65536,
    ) -> None:
        """Initialize the Rust-backed rate limit guard with capacity, refill rate, and bounded tracking."""
        if max_keys < 1:
            msg = "RateLimitGuard.max_keys must be at least 1"
            raise ValueError(msg)
        self._capacity = max(1, int(capacity))
        self._refill_rate = max(0.0, float(refill_rate))
        self._max_keys = int(max_keys)
        self._native = _vertebra.RateLimiter(self._capacity, self._refill_rate, self._max_keys)

    @property
    def capacity(self) -> int:
        """Maximum burst token bucket capacity (tokens, >= 1)."""
        return self._capacity

    @property
    def refill_rate(self) -> float:
        """Sustained token refill rate in tokens per second (>= 0.0)."""
        return self._refill_rate

    @property
    def max_keys(self) -> int:
        """Maximum number of tracked client keys retained by the native limiter (>= 1)."""
        return self._max_keys

    def allow(self, key: str = "default", tokens: int = 1) -> bool:
        """Return True if ``key`` has at least ``tokens`` available and consume them."""
        requested = max(1, int(tokens))
        return bool(self._native.acquire(key, requested))

    def remaining(self, key: str = "default") -> int:
        """Return the integer number of tokens currently available for ``key``."""
        return int(self._native.remaining(key))

    def reset_after(self, key: str = "default", tokens: int = 1) -> float:
        """Return seconds until ``tokens`` are available for ``key``, or ``inf`` when refill is disabled."""
        return float(self._native.reset_after(key, max(1, int(tokens))))


def trusted_client_key(request: "Request") -> str | None:
    """Extract the peer IP address from ``request.client`` without trusting forwarded headers."""
    client = getattr(request, "client", None)
    if client is None:
        return None
    host = client[0] if isinstance(client, tuple) and client else None
    if not isinstance(host, str) or not host.strip():
        return None
    return _normalize_ip_or_host(host)


def forwarded_client_key(
    *,
    trusted_proxies: Sequence[str | IPNetwork] = (),
    trusted_proxy_hops: int | None = None,
    header_name: str = "x-forwarded-for",
) -> "Callable[[Request], str | None]":
    """Build a rate-limit key extractor honoring ``header_name`` only from trusted proxy peers.

    Args:
        trusted_proxies: CIDR ranges or IP addresses of reverse proxies permitted to supply forwarded hops.
        trusted_proxy_hops: Optional right-hand hop count to read once the peer is trusted.
        header_name: Forwarded header name (default ``"x-forwarded-for"``).

    Returns:
        Callable extracting the canonical client key from a ``Request``.

    Raises:
        ImproperConfigurationError: When proxy network syntax, hop count, or header name is invalid.
    """
    networks: list[IPNetwork] = []
    for entry in trusted_proxies:
        if isinstance(entry, (IPv4Network, IPv6Network)):
            networks.append(entry)
        elif entry.strip():
            try:
                networks.append(ipaddress.ip_network(entry.strip(), strict=False))
            except ValueError as exc:
                msg = f"Invalid trusted proxy CIDR or IP address: {entry!r}"
                raise ImproperConfigurationError(msg) from exc
        else:
            msg = f"Invalid trusted proxy entry: {entry!r}"
            raise ImproperConfigurationError(msg)

    if trusted_proxy_hops is not None and (type(trusted_proxy_hops) is not int or trusted_proxy_hops < 1):
        msg = "forwarded_client_key.trusted_proxy_hops must be a positive integer when set"
        raise ImproperConfigurationError(msg)
    if trusted_proxy_hops is not None and not networks:
        msg = "forwarded_client_key.trusted_proxy_hops requires non-empty trusted_proxies"
        raise ImproperConfigurationError(msg)

    if not header_name.strip():
        msg = "forwarded_client_key.header_name must be a non-empty header name"
        raise ImproperConfigurationError(msg)

    normalized_networks = tuple(networks)
    normalized_header = header_name.strip().lower()

    def extract_forwarded(request: "Request") -> str | None:
        peer = trusted_client_key(request)
        if normalized_networks:
            peer_ip = _parse_ip(peer)
            if peer_ip is None or not any(peer_ip in net for net in normalized_networks):
                return peer
            lines = request.headers.get_all(normalized_header)
            if trusted_proxy_hops is not None:
                hop = _forwarded_hop(lines, trusted_proxy_hops)
                return _normalize_ip_or_host(hop) if hop is not None else peer
            hops = [part.strip() for line in lines for part in line.split(",") if part.strip()]
            for hop in reversed(hops):
                hop_ip = _parse_ip(hop)
                if hop_ip is not None and any(hop_ip in net for net in normalized_networks):
                    continue
                return _normalize_ip_or_host(hop)
            if hops:
                return _normalize_ip_or_host(hops[0])
            return peer

        return peer

    return extract_forwarded


def composite_rate_limit_key(
    *,
    pepper: bytes,
    client_extractor: "Callable[[Request], str | None]" = trusted_client_key,
    subject_extractor: "Callable[[Request], str | None] | None" = None,
    include_route: bool = True,
    scope: str = "",
) -> "Callable[[Request], str | None]":
    """Build a composite rate-limit key extractor using HMAC-peppered subject digests with zero raw PII.

    Args:
        pepper: Secret bytes (>= 32 bytes) used for HMAC-SHA256 subject digests.
        client_extractor: Callable extracting the trusted client key from the request.
        subject_extractor: Optional callable extracting a normalized subject/account identifier.
        include_route: Include ``METHOD path`` in the composite key when True.
        scope: Optional namespace prefix distinguishing independent limiters.

    Returns:
        Callable producing an opaque composite bucket key or ``None`` when neither client nor subject exists.

    Raises:
        ImproperConfigurationError: When ``pepper`` is shorter than 32 bytes.
    """
    raw_pepper: object = pepper
    if type(raw_pepper) is not bytes or len(pepper) < _MIN_PEPPER_BYTES:
        msg = f"composite_rate_limit_key.pepper must be bytes of at least {_MIN_PEPPER_BYTES} bytes"
        raise ImproperConfigurationError(msg)
    prefix = f"{scope.strip()}:" if scope.strip() else ""

    def extract_composite(request: "Request") -> str | None:
        client = client_extractor(request)
        subject = subject_extractor(request) if subject_extractor is not None else None
        if not client and not subject:
            return None
        parts: list[str] = []
        if include_route:
            parts.append(f"r:{request.method.upper()} {request.path}")
        if client:
            parts.append(f"c:{client}")
        if subject:
            digest = hmac.digest(
                pepper,
                _COMPOSITE_SUBJECT_DOMAIN + subject.encode("utf-8"),
                hashlib.sha256,
            ).hex()
            parts.append(f"s:{digest}")
        return f"{prefix}{'|'.join(parts)}"

    return extract_composite


@runtime_checkable
class RateLimitStore(Protocol):
    """Protocol for shared asynchronous rate-limit counter stores."""

    async def hit(
        self,
        key: str,
        *,
        limit: int,
        window_seconds: float,
        cost: int = 1,
    ) -> RateLimitDecision:
        """Record ``cost`` hits for ``key`` within ``window_seconds`` and return a ``RateLimitDecision``."""
        ...


_RATE_LIMIT_SHARD_COUNT = 16


class _RateLimitShard:
    """Single lock shard owning a partition of fixed-window rate-limit buckets."""

    __slots__ = ("buckets", "expiry_heap", "lock")

    def __init__(self) -> None:
        self.buckets: dict[str, tuple[float, int, int]] = {}
        self.expiry_heap: _ExpiryHeap[str, float] = _ExpiryHeap()
        self.lock = threading.Lock()

    def prune_locked(self, now: float, *, limit: int | None = None) -> int:
        return self.expiry_heap.prune(
            now,
            get_expiry=lambda k: entry[0] if (entry := self.buckets.get(k)) is not None else None,
            remove=self.buckets.pop,
            limit=limit,
        )

    def pop_live_locked(self) -> None:
        self.expiry_heap.pop_live(
            get_expiry=lambda k: entry[0] if (entry := self.buckets.get(k)) is not None else None,
            remove=self.buckets.pop,
        )

    def peek_live_expiry_locked(self) -> float | None:
        heap = self.expiry_heap._heap
        while heap:
            expiry, key = heap[0]
            entry = self.buckets.get(key)
            if entry is not None and entry[0] == expiry:
                return float(expiry)
            heapq.heappop(heap)
        return None


class MemoryRateLimitStore:
    """Thread-safe fixed-window in-memory ``RateLimitStore`` with sharded locks and bounded O(log N) eviction."""

    __slots__ = ("_clock", "_count_lock", "_max_keys", "_shard_mask", "_shards", "_size")

    def __init__(
        self,
        *,
        max_keys: int = 65536,
        clock: Callable[[], float] | None = None,
    ) -> None:
        """Initialize an empty in-memory fixed-window rate-limit store."""
        if type(max_keys) is not int or max_keys < 1:
            msg = "MemoryRateLimitStore.max_keys must be a positive integer"
            raise ValueError(msg)
        self._max_keys = max_keys
        self._clock: Callable[[], float] = clock or time.monotonic
        shard_count = _RATE_LIMIT_SHARD_COUNT if max_keys >= _RATE_LIMIT_SHARD_COUNT else 1
        self._shard_mask = shard_count - 1
        self._shards: tuple[_RateLimitShard, ...] = tuple(_RateLimitShard() for _ in range(shard_count))
        self._count_lock = threading.Lock()
        self._size = 0

    @property
    def _buckets(self) -> dict[str, tuple[float, int, int]]:
        merged: dict[str, tuple[float, int, int]] = {}
        for shard in self._shards:
            with shard.lock:
                merged.update(shard.buckets)
        return merged

    async def hit(
        self,
        key: str,
        *,
        limit: int,
        window_seconds: float,
        cost: int = 1,
    ) -> RateLimitDecision:
        """Increment the fixed-window counter for ``key`` and enforce ``limit``."""
        _validate_hit_args(limit=limit, window_seconds=window_seconds, cost=cost)
        now = float(self._clock())
        slot = int(now // window_seconds)
        expires_at = (slot + 1) * window_seconds
        shard = self._shards[hash(key) & self._shard_mask] if self._shard_mask else self._shards[0]
        needs_global_evict = False
        with shard.lock:
            existing = shard.buckets.get(key)
            if existing is not None and existing[0] > now and existing[1] == slot and existing[0] == expires_at:
                count = existing[2] + cost
                shard.buckets[key] = (expires_at, slot, count)
            else:
                pruned = shard.prune_locked(now, limit=_AMORTIZED_PRUNE_LIMIT)
                if pruned:
                    with self._count_lock:
                        self._size -= pruned
                if key in shard.buckets:
                    count = cost
                    shard.buckets[key] = (expires_at, slot, count)
                    shard.expiry_heap.push(expires_at, key)
                    shard.expiry_heap.compact_if_needed(
                        len(shard.buckets),
                        lambda: ((entry[0], k) for k, entry in shard.buckets.items()),
                    )
                else:
                    with self._count_lock:
                        if self._size < self._max_keys:
                            self._size += 1
                            count = cost
                        else:
                            needs_global_evict = True
                            count = 0
                    if not needs_global_evict:
                        shard.buckets[key] = (expires_at, slot, count)
                        shard.expiry_heap.push(expires_at, key)
                        shard.expiry_heap.compact_if_needed(
                            len(shard.buckets),
                            lambda: ((entry[0], k) for k, entry in shard.buckets.items()),
                        )

        if needs_global_evict:
            count = self._insert_with_global_evict(shard, key, expires_at, slot, cost, now)

        if count <= limit:
            return RateLimitDecision(allowed=True)
        retry_after = max(1, math.ceil(expires_at - now))
        return RateLimitDecision(allowed=False, retry_after=retry_after)

    async def purge_expired(self) -> int:
        """Remove expired rate-limit buckets and return the number pruned."""
        now = float(self._clock())
        total_pruned = 0
        for shard in self._shards:
            with shard.lock:
                pruned = shard.prune_locked(now)
                if pruned:
                    with self._count_lock:
                        self._size -= pruned
                    total_pruned += pruned
        return total_pruned

    def _insert_with_global_evict(
        self,
        target_shard: _RateLimitShard,
        key: str,
        expires_at: float,
        slot: int,
        cost: int,
        now: float,
    ) -> int:
        with contextlib.ExitStack() as stack:
            for shard in self._shards:
                stack.enter_context(shard.lock)
            existing = target_shard.buckets.get(key)
            if existing is not None and existing[0] > now and existing[1] == slot and existing[0] == expires_at:
                count = existing[2] + cost
                target_shard.buckets[key] = (expires_at, slot, count)
                return count
            total_pruned = 0
            for shard in self._shards:
                total_pruned += shard.prune_locked(now)
            with self._count_lock:
                if total_pruned:
                    self._size -= total_pruned
                if key not in target_shard.buckets:
                    while self._size >= self._max_keys:
                        victim_shard: _RateLimitShard | None = None
                        victim_expiry: float | None = None
                        for shard in self._shards:
                            cand = shard.peek_live_expiry_locked()
                            if cand is not None and (victim_expiry is None or cand < victim_expiry):
                                victim_expiry = cand
                                victim_shard = shard
                        if victim_shard is None:
                            self._size = 0
                            break
                        victim_shard.pop_live_locked()
                        self._size -= 1
                    self._size += 1
            count = cost
            target_shard.buckets[key] = (expires_at, slot, count)
            target_shard.expiry_heap.push(expires_at, key)
            target_shard.expiry_heap.compact_if_needed(
                len(target_shard.buckets),
                lambda: ((entry[0], k) for k, entry in target_shard.buckets.items()),
            )
            return count


class KVRateLimitStore:
    """Fixed-window ``RateLimitStore`` backed by any ``KeyValueStoreProtocol``."""

    __slots__ = ("_clock", "_key_prefix", "_locks", "_store")

    def __init__(
        self,
        store: "KeyValueStoreProtocol",
        *,
        key_prefix: str = "vertebra:rate_limit",
        clock: Callable[[], float] | None = None,
    ) -> None:
        """Wrap ``store`` as a fixed-window ``RateLimitStore``."""
        if not key_prefix.strip():
            msg = "KVRateLimitStore.key_prefix must be non-empty"
            raise ImproperConfigurationError(msg)
        self._store = store
        self._key_prefix = key_prefix.strip(":")
        self._clock: Callable[[], float] = clock or time.time
        self._locks = _KeyedAsyncLocks()

    @property
    def store(self) -> "KeyValueStoreProtocol":
        """Underlying key-value store backing fixed-window counters."""
        return self._store

    async def hit(
        self,
        key: str,
        *,
        limit: int,
        window_seconds: float,
        cost: int = 1,
    ) -> RateLimitDecision:
        """Increment the hashed fixed-window counter under a per-key lock and return a ``RateLimitDecision``."""
        _validate_hit_args(limit=limit, window_seconds=window_seconds, cost=cost)
        async with self._locks.lock(key):
            now = float(self._clock())
            slot = int(now // window_seconds)
            storage_key = _hashed_bucket_key(self._key_prefix, slot, key)
            raw = await self._store.get(storage_key)
            used = int(raw) if raw is not None else 0
            used += cost
            ttl = max(1, math.ceil(window_seconds))
            await self._store.set(storage_key, str(used).encode("ascii"), expires_in=ttl)
            if used <= limit:
                return RateLimitDecision(allowed=True)
            retry_after = max(1, math.ceil((slot + 1) * window_seconds - now))
            return RateLimitDecision(allowed=False, retry_after=retry_after)


class CacheRateLimitStore:
    """Fixed-window ``RateLimitStore`` backed by ``AsyncCacheStore`` (``shm://``, ``redis://``, ``valkey://``, or ``memory://``)."""

    __slots__ = ("_cache", "_clock", "_closed", "_key_prefix", "_owns_cache", "_ttl_checked", "_ttl_checked_lock")

    def __init__(
        self,
        url: str | AsyncCacheStore = "memory://",
        *,
        key_prefix: str = "vertebra:rate_limit",
        clock: Callable[[], float] | None = None,
    ) -> None:
        """Initialize a shared fixed-window rate-limit store over ``url`` or an existing ``AsyncCacheStore``."""
        normalized_prefix = key_prefix.strip(":")
        if not key_prefix.strip() or not normalized_prefix:
            msg = "CacheRateLimitStore.key_prefix must be non-empty"
            raise ImproperConfigurationError(msg)
        if isinstance(url, str):
            if not url.strip():
                msg = "CacheRateLimitStore.url must be non-empty"
                raise ImproperConfigurationError(msg)
            self._cache = AsyncCacheStore(url, _clock=clock)
            self._owns_cache = True
        else:
            self._cache = url
            self._owns_cache = False
        self._key_prefix = normalized_prefix
        self._clock: Callable[[], float] = clock or time.time
        self._closed = False
        self._ttl_checked: OrderedDict[str, None] = OrderedDict()
        self._ttl_checked_lock = threading.Lock()

    @property
    def cache(self) -> AsyncCacheStore:
        """Underlying ``AsyncCacheStore`` holding fixed-window counters."""
        return self._cache

    @property
    def key_prefix(self) -> str:
        """Namespace prefix applied to hashed rate-limit bucket keys."""
        return self._key_prefix

    async def hit(
        self,
        key: str,
        *,
        limit: int,
        window_seconds: float,
        cost: int = 1,
    ) -> RateLimitDecision:
        """Increment the atomic fixed-window counter in the backing cache and return a ``RateLimitDecision``."""
        _validate_hit_args(limit=limit, window_seconds=window_seconds, cost=cost)
        now = float(self._clock())
        slot = int(now // window_seconds)
        expires_at = (slot + 1) * window_seconds
        bucket_key = _hashed_bucket_key(self._key_prefix, slot, key)
        ttl = max(0.001, float(window_seconds))
        count = await self._cache.incr(bucket_key, cost)
        if count <= cost:
            await self._cache.touch(bucket_key, ttl=ttl)
            self._mark_ttl_checked(bucket_key)
        elif not self._is_ttl_checked(bucket_key):
            if await self._cache.remaining_ttl(bucket_key) is None:
                await self._cache.touch(bucket_key, ttl=ttl)
            self._mark_ttl_checked(bucket_key)
        if count <= limit:
            return RateLimitDecision(allowed=True)
        retry_after = max(1, math.ceil(expires_at - now))
        return RateLimitDecision(allowed=False, retry_after=retry_after)

    async def aclose(self) -> None:
        """Close the backing ``AsyncCacheStore`` when owned by this rate-limit store."""
        if self._owns_cache and not self._closed:
            self._closed = True
            await self._cache.aclose()

    def _is_ttl_checked(self, bucket_key: str) -> bool:
        with self._ttl_checked_lock:
            return bucket_key in self._ttl_checked

    def _mark_ttl_checked(self, bucket_key: str) -> None:
        with self._ttl_checked_lock:
            self._ttl_checked[bucket_key] = None
            self._ttl_checked.move_to_end(bucket_key)
            while len(self._ttl_checked) > 4096:
                self._ttl_checked.popitem(last=False)


def resolve_rate_limit_store(config: "RateLimitConfig") -> tuple[RateLimitStore | None, bool]:
    """Resolve the effective ``RateLimitStore`` and ownership flag from ``RateLimitConfig``."""
    if config.store is not None:
        return config.store, False
    if config.store_url is not None:
        return CacheRateLimitStore(config.store_url, key_prefix=config.store_key_prefix), True
    return None, False


class _RespRateLimitStore:
    """Shared RESP3 atomic Lua fixed-window ``RateLimitStore`` for Redis and Valkey drivers."""

    __slots__ = ("_driver", "_key_prefix")

    def __init__(
        self,
        driver: Any,
        *,
        key_prefix: str = "vertebra:rate_limit",
    ) -> None:
        """Initialize the RESP rate-limit store with a driver exposing ``eval_script(script, keys, args)``."""
        if not callable(getattr(driver, "eval_script", None)):
            msg = f"{type(self).__name__} driver must expose eval_script(script, keys, args)"
            raise ImproperConfigurationError(msg)
        if not key_prefix.strip():
            msg = f"{type(self).__name__}.key_prefix must be non-empty"
            raise ImproperConfigurationError(msg)
        self._driver = driver
        self._key_prefix = key_prefix.strip(":")

    @property
    def driver(self) -> Any:
        """Underlying Redis or Valkey driver."""
        return self._driver

    @property
    def script(self) -> str:
        """Atomic Lua script executing ``INCRBY`` + ``PEXPIRE`` on first hit."""
        return _RESP_FIXED_WINDOW_LUA

    async def hit(
        self,
        key: str,
        *,
        limit: int,
        window_seconds: float,
        cost: int = 1,
    ) -> RateLimitDecision:
        """Atomically increment ``key`` via ``eval_script`` and return a ``RateLimitDecision``."""
        _validate_hit_args(limit=limit, window_seconds=window_seconds, cost=cost)
        digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
        storage_key = f"{self._key_prefix}:{digest}"
        window_ms = max(1, math.ceil(window_seconds * 1000.0))
        result = self._driver.eval_script(_RESP_FIXED_WINDOW_LUA, [storage_key], [cost, window_ms])
        if inspect.isawaitable(result):
            result = await result
        if not isinstance(result, (list, tuple)) or len(result) < 2:
            msg = f"{type(self).__name__} Lua script returned unexpected result: {result!r}"
            raise RuntimeError(msg)
        current = int(result[0])
        ttl_ms = int(result[1])
        if current <= limit:
            return RateLimitDecision(allowed=True)
        retry_after = max(1, math.ceil(max(1, ttl_ms) / 1000.0))
        return RateLimitDecision(allowed=False, retry_after=retry_after)


class RedisRateLimitStore(_RespRateLimitStore):
    """Atomic Lua fixed-window ``RateLimitStore`` executing over a Vertebra Redis driver."""

    __slots__ = ()


class ValkeyRateLimitStore(_RespRateLimitStore):
    """Atomic Lua fixed-window ``RateLimitStore`` executing over a Vertebra Valkey driver."""

    __slots__ = ()


class SQLSpecRateLimitStore:
    """Atomic fixed-window ``RateLimitStore`` backed by a Postgres or SQLite SQLSpec table."""

    __slots__ = (
        "_clock",
        "_config",
        "_ddl_sql",
        "_dialect",
        "_is_async",
        "_key_prefix",
        "_purge_sql_cached",
        "_table_name",
        "_upsert_sql_cached",
    )

    def __init__(
        self,
        config: Any,
        *,
        table_name: str = "vertebra_rate_limits",
        key_prefix: str = "vertebra:rate_limit",
        clock: Callable[[], float] | None = None,
    ) -> None:
        """Initialize the SQLSpec rate-limit store for a sync or async SQLSpec configuration."""
        ensure_module("sqlspec", package="sqlspec", install_package="sqlspec")
        self._table_name = validate_identifier(table_name, "table_name", allow_dots=True, allow_hyphens=False)
        if not key_prefix.strip():
            msg = "SQLSpecRateLimitStore.key_prefix must be non-empty"
            raise ImproperConfigurationError(msg)
        self._config = config
        self._is_async = bool(getattr(config, "is_async", False))
        self._dialect = _resolve_sql_dialect(config)
        self._key_prefix = key_prefix.strip(":")
        self._clock: Callable[[], float] = clock or time.time
        table = self._table_name
        idx = f"idx_{table.replace('.', '_')}_expires_at"
        if self._dialect == "postgres":
            self._ddl_sql: tuple[str, ...] = (
                (
                    f"CREATE TABLE IF NOT EXISTS {table} ("
                    "bucket_key VARCHAR(255) PRIMARY KEY, "
                    "count BIGINT NOT NULL, "
                    "expires_at DOUBLE PRECISION NOT NULL"
                    ")"
                ),
                f"CREATE INDEX IF NOT EXISTS {idx} ON {table} (expires_at)",
            )
            self._upsert_sql_cached: str = (
                f"INSERT INTO {table} (bucket_key, count, expires_at) "
                "VALUES ($1, $2, $3) "
                "ON CONFLICT (bucket_key) DO UPDATE SET "
                f"count = CASE WHEN {table}.expires_at <= $4 THEN EXCLUDED.count ELSE {table}.count + EXCLUDED.count END, "
                f"expires_at = CASE WHEN {table}.expires_at <= $5 THEN EXCLUDED.expires_at ELSE {table}.expires_at END "
                "RETURNING count"
            )
            self._purge_sql_cached: str = f"DELETE FROM {table} WHERE expires_at <= $1"
        else:
            self._ddl_sql = (
                (
                    f"CREATE TABLE IF NOT EXISTS {table} ("
                    "bucket_key TEXT PRIMARY KEY, "
                    "count INTEGER NOT NULL, "
                    "expires_at REAL NOT NULL"
                    ")"
                ),
                f"CREATE INDEX IF NOT EXISTS {idx} ON {table} (expires_at)",
            )
            self._upsert_sql_cached = (
                f"INSERT INTO {table} (bucket_key, count, expires_at) "
                "VALUES (?, ?, ?) "
                "ON CONFLICT(bucket_key) DO UPDATE SET "
                f"count = CASE WHEN {table}.expires_at <= ? THEN excluded.count ELSE {table}.count + excluded.count END, "
                f"expires_at = CASE WHEN {table}.expires_at <= ? THEN excluded.expires_at ELSE {table}.expires_at END "
                "RETURNING count"
            )
            self._purge_sql_cached = f"DELETE FROM {table} WHERE expires_at <= ?"

    @property
    def table_name(self) -> str:
        """Validated SQL table name storing rate-limit counters."""
        return self._table_name

    @property
    def dialect(self) -> str:
        """Normalized SQL dialect (``'sqlite'`` or ``'postgres'``)."""
        return self._dialect

    def ddl(self) -> tuple[str, ...]:
        """Return idempotent CREATE TABLE and expiration index DDL statements."""
        return self._ddl_sql

    async def create_table(self) -> None:
        """Create the backing rate-limit counter table and expiry index if absent."""
        if not self._is_async:
            await run_sync(self._create_table_sync)
            return
        async with self._config.provide_session() as driver:
            for statement in self._ddl_sql:
                await driver.execute(statement)
            await _commit_driver_async(driver)

    async def hit(
        self,
        key: str,
        *,
        limit: int,
        window_seconds: float,
        cost: int = 1,
    ) -> RateLimitDecision:
        """Atomically upsert and increment the bucket counter and return a ``RateLimitDecision``."""
        _validate_hit_args(limit=limit, window_seconds=window_seconds, cost=cost)
        now = float(self._clock())
        slot = int(now // window_seconds)
        expires_at = (slot + 1) * window_seconds
        bucket_key = _hashed_bucket_key(self._key_prefix, slot, key)
        if not self._is_async:
            count = await run_sync(self._hit_sync, bucket_key, cost, expires_at, now)
        else:
            count = await self._hit_async(bucket_key, cost, expires_at, now)
        if count <= limit:
            return RateLimitDecision(allowed=True)
        retry_after = max(1, math.ceil(expires_at - now))
        return RateLimitDecision(allowed=False, retry_after=retry_after)

    async def purge_expired(self) -> int:
        """Delete expired rate-limit bucket rows and return the number of rows removed."""
        now = float(self._clock())
        if not self._is_async:
            return await run_sync(self._purge_expired_sync, now)
        async with self._config.provide_session() as driver:
            result = await driver.execute(self._purge_sql_cached, now)
            await _commit_driver_async(driver)
        return _extract_row_count(result)

    async def _hit_async(self, bucket_key: str, cost: int, expires_at: float, now: float) -> int:
        async with self._config.provide_session() as driver:
            count = await driver.select_value(self._upsert_sql_cached, bucket_key, cost, expires_at, now, now)
            await _commit_driver_async(driver)
        return int(count)

    def _hit_sync(self, bucket_key: str, cost: int, expires_at: float, now: float) -> int:
        with self._config.provide_session() as driver:
            count = driver.select_value(self._upsert_sql_cached, bucket_key, cost, expires_at, now, now)
            _commit_driver_sync(driver)
        return int(count)

    def _create_table_sync(self) -> None:
        with self._config.provide_session() as driver:
            for statement in self._ddl_sql:
                driver.execute(statement)
            _commit_driver_sync(driver)

    def _purge_expired_sync(self, now: float) -> int:
        with self._config.provide_session() as driver:
            result = driver.execute(self._purge_sql_cached, now)
            _commit_driver_sync(driver)
        return _extract_row_count(result)


_MIN_PEPPER_BYTES: Final[int] = 32
_COMPOSITE_SUBJECT_DOMAIN: Final[bytes] = b"vertebra:rate-limit:composite-subject\x00"
_RESP_FIXED_WINDOW_LUA: Final[str] = (
    "local current = redis.call('INCRBY', KEYS[1], tonumber(ARGV[1]))\n"
    "if current == tonumber(ARGV[1]) then\n"
    "  redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]))\n"
    "end\n"
    "local ttl = redis.call('PTTL', KEYS[1])\n"
    "if ttl < 0 then\n"
    "  redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]))\n"
    "  ttl = tonumber(ARGV[2])\n"
    "end\n"
    "return {current, ttl}\n"
)


def _parse_ip(value: str | None) -> IPv4Address | IPv6Address | None:
    if not value:
        return None
    try:
        return ipaddress.ip_address(value.strip())
    except ValueError:
        return None


def _normalize_ip_or_host(value: str) -> str:
    stripped = value.strip()
    parsed = _parse_ip(stripped)
    return parsed.compressed if parsed is not None else stripped


def _validate_hit_args(*, limit: int, window_seconds: float, cost: int) -> None:
    if type(limit) is not int or limit < 1:
        msg = "RateLimitStore.hit limit must be a positive integer"
        raise ValueError(msg)
    if isinstance(window_seconds, bool) or window_seconds <= 0 or not math.isfinite(window_seconds):
        msg = "RateLimitStore.hit window_seconds must be a positive finite number"
        raise ValueError(msg)
    if type(cost) is not int or cost < 1:
        msg = "RateLimitStore.hit cost must be a positive integer"
        raise ValueError(msg)


def _hashed_bucket_key(prefix: str, slot: int, key: str) -> str:
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
    return f"{prefix}:{slot}:{digest}"


def _resolve_sql_dialect(config: Any) -> str:
    for candidate in (
        getattr(config, "dialect", None),
        getattr(getattr(config, "statement_config", None), "dialect", None),
        getattr(getattr(config, "driver_type", None), "dialect", None),
        type(config).__name__,
    ):
        if isinstance(candidate, str) and candidate.strip():
            lowered = candidate.strip().lower()
            if "postgres" in lowered or "asyncpg" in lowered or "psycopg" in lowered:
                return "postgres"
            if "sqlite" in lowered:
                return "sqlite"
    msg = (
        f"Unsupported SQLSpec dialect for SQLSpecRateLimitStore: {type(config).__name__!r}; "
        "only PostgreSQL and SQLite dialects are supported"
    )
    raise ImproperConfigurationError(msg)


def _extract_row_count(result: Any) -> int:
    raw = getattr(result, "rows_affected", None)
    if raw is None or raw < 0:
        raw = getattr(result, "num_rows", 0)
    return int(raw) if raw is not None and raw >= 0 else 0


async def _commit_driver_async(driver: Any) -> None:
    commit_fn = getattr(driver, "commit", None)
    if callable(commit_fn):
        res = commit_fn()
        if inspect.isawaitable(res):
            await res


def _commit_driver_sync(driver: Any) -> None:
    commit_fn = getattr(driver, "commit", None)
    if callable(commit_fn):
        commit_fn()
