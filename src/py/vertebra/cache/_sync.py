"""Synchronous framework-neutral cache store across memory, SHM, Valkey, Redis, and object storage."""

from __future__ import annotations

import collections
import hashlib
import logging
import math
import threading
import time
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import parse_qs, urlsplit

from vertebra.cache._types import CacheStats
from vertebra.typing import PreconditionError
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

    from vertebra._vertebra import ShmCache
    from vertebra.db.adapters.redis._sync import SyncRedisDriver
    from vertebra.db.adapters.valkey._sync import SyncValkeyDriver
    from vertebra.storage._store import SyncObjectStore

__all__ = ("SyncCacheStore",)

_SHM_MAX_KEY_BYTES = 128
_SHM_INLINE_MAX_VALUE_BYTES = 856
_SHM_DEFAULT_MAX_VALUE_BYTES = 65_536
_SHM_MAX_CONFIGURABLE_VALUE_BYTES = 4 * 1024 * 1024
_SHM_DEFAULT_ARENA_BYTES = 4 * 1024 * 1024
_SHM_MAX_ARENA_BYTES = 256 * 1024 * 1024
_SHM_MAX_CAPACITY = 1 << 20
_SHM_ALLOWED_QUERY_PARAMS = frozenset({"max_value_bytes", "arena_bytes", "capacity"})
_SHM_MAX_RAW_PREFIX_BYTES = 64
_SHM_DIGEST_BYTES = 16
_SHM_NS_DIGEST_BYTES = 12
_SHM_KEY_SEP = b"~"
_ENVELOPE_MAGIC = b"VTBSTORE\x01"
_VALKEY_SCHEMES = frozenset({"valkey", "valkeys"})
_REDIS_SCHEMES = frozenset({"redis", "rediss"})
_OBJECT_SCHEMES = frozenset({"s3", "gs", "az", "r2", "oci", "file"})
_SUPPORTED_SCHEMES = frozenset({"memory", "shm"}) | _VALKEY_SCHEMES | _REDIS_SCHEMES | _OBJECT_SCHEMES
_WILDCARD_CHARS = frozenset({"*", "?", "["})
_CAPPED_PROBES = 1024
_CAPPED_SCHEME_ERROR = "capped append requires a memory, redis, valkey, or object-storage cache URL"
_APPEND_CAPPED_SCRIPT = """
local seq = redis.call('INCR', KEYS[2])
redis.call('RPUSH', KEYS[1], ARGV[1])
redis.call('LTRIM', KEYS[1], -tonumber(ARGV[2]), -1)
if tonumber(ARGV[3]) > 0 then
  redis.call('PEXPIRE', KEYS[1], ARGV[3])
  redis.call('PEXPIRE', KEYS[2], ARGV[3])
end
if ARGV[4] ~= '' then
  redis.call('PUBLISH', ARGV[4], seq .. '\\n' .. ARGV[1])
end
return seq
"""
_READ_CAPPED_SCRIPT = "return {redis.call('GET', KEYS[2]) or '0', redis.call('LRANGE', KEYS[1], 0, -1)}"


_logger = logging.getLogger(__name__)


def _parse_url_scheme(url: str) -> str:
    """Validate and return the lowercase scheme from a cache URL."""
    if "://" not in url:
        msg = f"Unsupported cache URL scheme in {url!r}"
        raise ValueError(msg)
    scheme = url.split("://", 1)[0].lower()
    if scheme not in _SUPPORTED_SCHEMES:
        msg = f"Unsupported cache URL scheme: {scheme!r}"
        raise ValueError(msg)
    return scheme


def _validate_key_prefix(key_prefix: str) -> str:
    """Validate a cache namespace prefix, rejecting empty strings and glob wildcards."""
    if not key_prefix or not key_prefix.strip():
        msg = "key_prefix must not be empty"
        raise ValueError(msg)
    if any(ch in _WILDCARD_CHARS for ch in key_prefix):
        msg = f"key_prefix must not contain glob wildcards: {key_prefix!r}"
        raise ValueError(msg)
    return key_prefix


def _parse_shm_url(url: str) -> tuple[str, dict[str, int]]:
    """Extract a clean POSIX segment name and validated integer query parameters from a ``shm://`` URL."""
    parsed = urlsplit(url)
    if parsed.fragment:
        msg = f"shm:// URLs do not accept a fragment: {url!r}"
        raise ValueError(msg)
    segment = f"{parsed.netloc}{parsed.path}".strip("/").replace("/", "-") or "vertebra-cache"
    params: dict[str, int] = {}
    if parsed.query:
        raw_params = parse_qs(parsed.query, keep_blank_values=True, strict_parsing=True)
        for key, values in raw_params.items():
            if key not in _SHM_ALLOWED_QUERY_PARAMS:
                msg = f"Unsupported shm:// query parameter: {key!r}"
                raise ValueError(msg)
            if len(values) != 1:
                msg = f"Duplicate shm:// query parameter: {key!r}"
                raise ValueError(msg)
            raw_val = values[0].strip()
            if not raw_val or "_" in raw_val or not raw_val.isascii():
                msg = f"Invalid integer value for shm:// query parameter {key!r}: {values[0]!r}"
                raise ValueError(msg)
            try:
                params[key] = int(raw_val, 10)
            except ValueError as exc:
                msg = f"Invalid integer value for shm:// query parameter {key!r}: {values[0]!r}"
                raise ValueError(msg) from exc
    return segment, params


def _validate_shm_config(
    *,
    max_value_bytes: int | None,
    arena_bytes: int | None,
    capacity: int,
) -> tuple[int, int]:
    """Validate and resolve SHM ``(max_value_bytes, arena_bytes)`` bounds."""
    if isinstance(capacity, bool) or capacity < 1:
        msg = "capacity must be >= 1"
        raise ValueError(msg)
    if max_value_bytes is not None and (
        isinstance(max_value_bytes, bool) or max_value_bytes < 1 or max_value_bytes > _SHM_MAX_CONFIGURABLE_VALUE_BYTES
    ):
        msg = f"max_value_bytes must be between 1 and {_SHM_MAX_CONFIGURABLE_VALUE_BYTES}"
        raise ValueError(msg)
    if arena_bytes is not None and (
        isinstance(arena_bytes, bool) or arena_bytes < 0 or arena_bytes > _SHM_MAX_ARENA_BYTES
    ):
        msg = f"arena_bytes must be between 0 and {_SHM_MAX_ARENA_BYTES}"
        raise ValueError(msg)

    effective_max_value = _SHM_DEFAULT_MAX_VALUE_BYTES if max_value_bytes is None else max_value_bytes
    if effective_max_value <= _SHM_INLINE_MAX_VALUE_BYTES:
        return effective_max_value, 0

    aligned_max = (effective_max_value + 7) & ~7
    if arena_bytes is None:
        effective_arena = _SHM_DEFAULT_ARENA_BYTES if aligned_max * 8 <= _SHM_DEFAULT_ARENA_BYTES else 0
    elif arena_bytes == 0:
        effective_arena = 0
    else:
        if arena_bytes <= aligned_max:
            msg = f"arena_bytes ({arena_bytes}) must exceed aligned max_value_bytes ({aligned_max})"
            raise ValueError(msg)
        effective_arena = arena_bytes
    return effective_max_value, effective_arena


def _utf8_prefix_slice(data: bytes, max_bytes: int) -> bytes:
    """Slice ``data`` to at most ``max_bytes`` without splitting a multi-byte UTF-8 sequence."""
    if len(data) <= max_bytes:
        return data
    end = max_bytes
    while end > 0 and (data[end] & 0xC0) == 0x80:
        end -= 1
    return data[:end]


def _shm_namespace_prefix(key_prefix: str) -> bytes:
    """Return a bounded UTF-8 namespace prefix for POSIX shared-memory keys."""
    raw = key_prefix.encode("utf-8")
    if len(raw) <= _SHM_MAX_RAW_PREFIX_BYTES:
        return raw
    token = hashlib.blake2b(raw, digest_size=_SHM_NS_DIGEST_BYTES).hexdigest()
    return f"ns~{token}:".encode("ascii")


def _encode_shm_key(key_prefix: str, key: str) -> bytes:
    """Encode ``key_prefix + key`` to at most 128 UTF-8 bytes with BLAKE2b truncation."""
    ns_prefix = _shm_namespace_prefix(key_prefix)
    key_bytes = key.encode("utf-8")
    combined = ns_prefix + key_bytes
    if len(combined) <= _SHM_MAX_KEY_BYTES:
        return combined
    full_prefixed = key_prefix.encode("utf-8") + key_bytes
    digest = hashlib.blake2b(full_prefixed, digest_size=_SHM_DIGEST_BYTES).hexdigest().encode("ascii")
    max_slice = _SHM_MAX_KEY_BYTES - len(_SHM_KEY_SEP) - len(digest)
    return _utf8_prefix_slice(combined, max_slice) + _SHM_KEY_SEP + digest


def _object_store_ns_dir(key_prefix: str) -> str:
    """Return a deterministic directory namespace for object-storage cache keys."""
    digest = hashlib.blake2b(key_prefix.encode("utf-8"), digest_size=_SHM_DIGEST_BYTES).hexdigest()
    return f"vtb-cache/{digest}"


def _object_store_key(ns_dir: str, key: str) -> str:
    """Encode a logical cache key into a segment-bounded object-storage key."""
    hex_key = key.encode("utf-8").hex()
    if not hex_key:
        return f"{ns_dir}/~.vtb"
    chunks = [hex_key[i : i + 64] for i in range(0, len(hex_key), 64)]
    return f"{ns_dir}/{'/'.join(chunks)}.vtb"


def _object_store_item_hex(ns_dir: str, item_path: str) -> str | None:
    """Extract the raw UTF-8 hex key from an object-storage path under ``ns_dir``."""
    prefix = f"{ns_dir}/"
    if not item_path.startswith(prefix):
        return None
    rel = item_path[len(prefix) :]
    if rel == "~.vtb":
        return ""
    if not rel.endswith(".vtb"):
        return None
    return rel[:-4].replace("/", "")


def _escape_redis_glob(text: str) -> str:
    """Escape Redis/Valkey ``SCAN MATCH`` glob metacharacters in literal key prefixes."""
    out: list[str] = []
    for ch in text:
        if ch in {"\\", "*", "?", "[", "]"}:
            out.append("\\")
        out.append(ch)
    return "".join(out)


def _resolve_px_ms(ttl: float) -> int:
    """Convert a positive TTL in seconds to millisecond ``PX`` precision."""
    return max(1, math.ceil(ttl * 1000))


def _parse_int_bytes(raw: bytes, key: str) -> int:
    """Strictly parse UTF-8 ASCII integer bytes or raise ``ValueError``."""
    try:
        text = raw.decode("utf-8").strip()
    except UnicodeDecodeError as exc:
        msg = f"Cache value for key {key!r} is not valid UTF-8 integer bytes"
        raise ValueError(msg) from exc
    if not text or "_" in text or not text.isascii():
        msg = f"Cache value for key {key!r} is not a valid integer"
        raise ValueError(msg)
    return int(text, 10)


def _is_redis_int_error(exc: Exception) -> bool:
    """Return True when a Redis/Valkey exception reports a non-integer value."""
    msg = str(exc).lower()
    return "not an integer" in msg or "out of range" in msg or "wrongtype" in msg


def _encode_envelope(value: bytes, deadline: float | None) -> bytes:
    """Encode an object-storage cache payload and optional deadline using centralized msgpack."""
    from vertebra.utils.serializers import encode_msgpack_bytes

    return _ENVELOPE_MAGIC + bytes(encode_msgpack_bytes((deadline, bytes(value))))


def _decode_envelope(raw: bytes) -> tuple[float | None, bytes]:
    """Decode an object-storage cache envelope into ``(deadline, payload)``."""
    if not raw.startswith(_ENVELOPE_MAGIC):
        msg = "Invalid cache object envelope magic or version"
        raise ValueError(msg)
    from vertebra.utils.serializers import decode_msgpack

    return cast(
        "tuple[float | None, bytes]", decode_msgpack(raw[len(_ENVELOPE_MAGIC) :], type=tuple[float | None, bytes])
    )


def _capped_driver_keys(driver_key: str) -> tuple[str, str]:
    """Return the log and sequence keys of a capped log, sharing one Redis hash tag."""
    return f"{{{driver_key}}}:log", f"{{{driver_key}}}:seq"


def _capped_slot_key(key: str, seq: int) -> str:
    return f"{key}:capped:{seq}"


def _capped_head_key(key: str) -> str:
    return f"{key}:capped:h"


def _decode_capped_head(raw: bytes) -> tuple[int, int] | None:
    seq, _, maxlen = raw.decode("ascii", "replace").partition(":")
    return (int(seq), int(maxlen)) if seq.isdigit() and maxlen.isdigit() else None


def _decode_capped_reply(reply: Any) -> tuple[int, list[bytes]]:
    """Decode the ``[last_seq, entries]`` reply of the capped read script."""
    raw_seq, raw_entries = reply
    seq = int(raw_seq.decode("ascii") if isinstance(raw_seq, bytes | bytearray) else raw_seq)
    return seq, [entry.encode("utf-8") if isinstance(entry, str) else bytes(entry) for entry in raw_entries or ()]


class _CappedLog:
    """Bounded append log of one ``memory://`` key."""

    __slots__ = ("entries", "expires_at", "seq")

    def __init__(self, maxlen: int) -> None:
        self.seq = 0
        self.entries: collections.deque[bytes] = collections.deque(maxlen=maxlen)
        self.expires_at: float | None = None


class _MemoryEntry:
    """Mutable LRU entry holding cached bytes and optional clock expiration."""

    __slots__ = ("expires_at", "value")

    def __init__(self, value: bytes, expires_at: float | None) -> None:
        self.value = value
        self.expires_at = expires_at

    def is_expired(self, now: float) -> bool:
        """Return True when the entry has an elapsed expiration timestamp."""
        return self.expires_at is not None and now >= self.expires_at


class _MemoryState:
    """Thread-safe bounded LRU state shared between sync and async memory stores."""

    __slots__ = (
        "capacity",
        "capped",
        "clock",
        "entries",
        "evictions",
        "expirations",
        "hits",
        "lock",
        "misses",
    )

    def __init__(self, capacity: int, clock: Callable[[], float]) -> None:
        self.capacity = capacity
        self.clock = clock
        self.entries: collections.OrderedDict[str, _MemoryEntry] = collections.OrderedDict()
        self.capped: dict[str, _CappedLog] = {}
        self.lock = threading.RLock()
        self.hits = 0
        self.misses = 0
        self.evictions = 0
        self.expirations = 0

    def record_hit(self) -> None:
        """Increment hit counter under lock."""
        with self.lock:
            self.hits += 1

    def record_miss(self) -> None:
        """Increment miss counter under lock."""
        with self.lock:
            self.misses += 1

    def get_with_expiry(self, key: str, *, record_stats: bool = True) -> tuple[bytes, float | None] | None:
        """Fetch live bytes and optional expiration timestamp under lock."""
        with self.lock:
            now = self.clock()
            entry = self.entries.get(key)
            if entry is None:
                if record_stats:
                    self.misses += 1
                return None
            if entry.is_expired(now):
                del self.entries[key]
                self.expirations += 1
                if record_stats:
                    self.misses += 1
                return None
            if record_stats:
                self.entries.move_to_end(key)
                self.hits += 1
            return entry.value, entry.expires_at

    def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        """Store ``key`` and ``value`` with optional TTL, evicting LRU entries if full."""
        with self.lock:
            now = self.clock()
            if effective_ttl is not None and effective_ttl <= 0:
                self.entries.pop(key, None)
                return
            expires_at = (now + effective_ttl) if effective_ttl is not None else None
            self.entries[key] = _MemoryEntry(value=value, expires_at=expires_at)
            self.entries.move_to_end(key)
            self._evict_locked(now)

    def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        """Insert ``key`` only when missing or expired."""
        with self.lock:
            now = self.clock()
            entry = self.entries.get(key)
            if entry is not None:
                if entry.is_expired(now):
                    del self.entries[key]
                    self.expirations += 1
                else:
                    return False
            if effective_ttl is not None and effective_ttl <= 0:
                return True
            expires_at = (now + effective_ttl) if effective_ttl is not None else None
            self.entries[key] = _MemoryEntry(value=value, expires_at=expires_at)
            self.entries.move_to_end(key)
            self._evict_locked(now)
            return True

    def delete(self, key: str) -> bool:
        """Remove ``key`` and return True if it existed and had not expired."""
        with self.lock:
            now = self.clock()
            entry = self.entries.pop(key, None)
            if entry is None:
                return False
            if entry.is_expired(now):
                self.expirations += 1
                return False
            return True

    def has(self, key: str) -> bool:
        """Return True if ``key`` exists and is unexpired without mutating hit/miss stats."""
        return self.get_with_expiry(key, record_stats=False) is not None

    def touch(self, key: str, effective_ttl: float | None) -> bool:
        """Update TTL on an existing live entry."""
        with self.lock:
            now = self.clock()
            entry = self.entries.get(key)
            if entry is None:
                return False
            if entry.is_expired(now):
                del self.entries[key]
                self.expirations += 1
                return False
            if effective_ttl is not None and effective_ttl <= 0:
                del self.entries[key]
                return True
            entry.expires_at = (now + effective_ttl) if effective_ttl is not None else None
            self.entries.move_to_end(key)
            return True

    def incr(self, key: str, delta: int, default_ttl: float | None) -> tuple[int, float | None]:
        """Atomically increment integer UTF-8 bytes or initialize with ``delta``."""
        with self.lock:
            now = self.clock()
            entry = self.entries.get(key)
            if entry is not None and entry.is_expired(now):
                del self.entries[key]
                self.expirations += 1
                entry = None
            if entry is not None:
                cur = _parse_int_bytes(entry.value, key)
                new_val = cur + delta
                entry.value = str(new_val).encode("utf-8")
                self.entries.move_to_end(key)
                return new_val, entry.expires_at
            if default_ttl is not None and default_ttl <= 0:
                return delta, None
            expires_at = (now + default_ttl) if default_ttl is not None else None
            self.entries[key] = _MemoryEntry(value=str(delta).encode("utf-8"), expires_at=expires_at)
            self.entries.move_to_end(key)
            self._evict_locked(now)
            return delta, expires_at

    def delete_prefix(self, prefix: str) -> int:
        """Remove all live entries whose logical keys start with ``prefix``."""
        with self.lock:
            now = self.clock()
            self._purge_expired_locked(now)
            to_remove = [k for k in self.entries if k.startswith(prefix)]
            for k in to_remove:
                del self.entries[k]
            return len(to_remove)

    def clear(self) -> None:
        """Remove all entries and capped logs from this memory store."""
        with self.lock:
            self.entries.clear()
            self.capped.clear()

    def stats(self) -> CacheStats:
        """Return a snapshot of current memory store counters."""
        with self.lock:
            self._purge_expired_locked(self.clock())
            return CacheStats(
                hits=self.hits,
                misses=self.misses,
                evictions=self.evictions,
                expirations=self.expirations,
                size=len(self.entries),
                capacity=self.capacity,
            )

    def append_capped(self, key: str, value: bytes, maxlen: int, effective_ttl: float | None) -> int:
        """Append to the capped log at ``key`` and return the new entry's sequence."""
        with self.lock:
            now = self.clock()
            log = self._live_capped_locked(key, now)
            if log is None or log.entries.maxlen != maxlen:
                fresh = _CappedLog(maxlen)
                if log is not None:
                    fresh.seq = log.seq
                    fresh.entries.extend(log.entries)
                log = self.capped[key] = fresh
            log.seq += 1
            log.entries.append(value)
            log.expires_at = now + effective_ttl if effective_ttl is not None else None
            return log.seq

    def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Return the last sequence and retained entries of the capped log at ``key``."""
        with self.lock:
            log = self._live_capped_locked(key, self.clock())
            return (0, []) if log is None else (log.seq, list(log.entries))

    def delete_capped(self, key: str) -> bool:
        """Delete the capped log at ``key``, returning whether a live log existed."""
        with self.lock:
            live = self._live_capped_locked(key, self.clock()) is not None
            self.capped.pop(key, None)
            return live

    def _live_capped_locked(self, key: str, now: float) -> _CappedLog | None:
        log = self.capped.get(key)
        if log is not None and log.expires_at is not None and now >= log.expires_at:
            del self.capped[key]
            return None
        return log

    def _purge_expired_locked(self, now: float) -> None:
        expired = [k for k, entry in self.entries.items() if entry.is_expired(now)]
        for k in expired:
            del self.entries[k]
            self.expirations += 1

    def _evict_locked(self, now: float) -> None:
        if len(self.entries) <= self.capacity:
            return
        self._purge_expired_locked(now)
        while len(self.entries) > self.capacity:
            self.entries.popitem(last=False)
            self.evictions += 1


class _BaseCacheStore:
    """Shared cache metadata, stats snapshot, SHM counter, and initialization logic."""

    __slots__ = (
        "_arena_bytes",
        "_capacity",
        "_clock",
        "_default_ttl",
        "_driver",
        "_expirations",
        "_hits",
        "_key_prefix",
        "_l1",
        "_l1_url",
        "_max_value_bytes",
        "_misses",
        "_ns_dir",
        "_raw_clock",
        "_scheme",
        "_shm",
        "_shm_arena_bytes",
        "_shm_max_value_bytes",
        "_shm_name",
        "_shm_ns_prefix",
        "_state",
        "_store",
        "_url",
    )

    _driver: Any
    _store: Any
    _l1: Any

    def _init_common(
        self,
        *,
        url: str,
        l1_url: str | None,
        capacity: int,
        default_ttl: float | None,
        key_prefix: str,
        clock: Callable[[], float] | None,
        max_value_bytes: int | None = None,
        arena_bytes: int | None = None,
        shared_state: _MemoryState | None = None,
        l1_store: Any = None,
    ) -> tuple[str, str]:
        if isinstance(capacity, bool) or capacity < 1:
            raise ValueError("capacity must be >= 1")
        scheme = _parse_url_scheme(url)
        if l1_url is not None and _parse_url_scheme(l1_url) == "shm":
            _, l1_params = _parse_shm_url(l1_url)
            _validate_shm_config(
                max_value_bytes=max_value_bytes if max_value_bytes is not None else l1_params.get("max_value_bytes"),
                arena_bytes=arena_bytes if arena_bytes is not None else l1_params.get("arena_bytes"),
                capacity=l1_params.get("capacity", capacity),
            )
        if scheme != "shm" and (max_value_bytes is not None or arena_bytes is not None):
            if max_value_bytes is not None and arena_bytes is not None:
                _validate_shm_config(max_value_bytes=max_value_bytes, arena_bytes=arena_bytes, capacity=capacity)
            elif max_value_bytes is not None:
                _validate_shm_config(max_value_bytes=max_value_bytes, arena_bytes=None, capacity=capacity)
            elif (
                isinstance(arena_bytes, bool)
                or arena_bytes is None
                or arena_bytes < 0
                or arena_bytes > _SHM_MAX_ARENA_BYTES
            ):
                msg = f"arena_bytes must be between 0 and {_SHM_MAX_ARENA_BYTES}"
                raise ValueError(msg)
        validated_prefix = _validate_key_prefix(key_prefix)
        self._url = url
        self._l1_url = l1_url
        self._scheme = scheme
        self._capacity = capacity
        self._default_ttl = default_ttl
        self._key_prefix = validated_prefix
        self._max_value_bytes = max_value_bytes
        self._arena_bytes = arena_bytes
        self._raw_clock = clock
        default_clock = time.time if scheme in _OBJECT_SCHEMES else time.monotonic
        self._clock: Callable[[], float] = clock if clock is not None else default_clock
        self._hits = 0
        self._misses = 0
        self._expirations = 0
        self._state: _MemoryState | None = None
        self._shm: ShmCache | None = None
        self._shm_name: str | None = None
        self._shm_max_value_bytes = _SHM_DEFAULT_MAX_VALUE_BYTES
        self._shm_arena_bytes = 0
        self._shm_ns_prefix = _shm_namespace_prefix(validated_prefix)
        self._driver = None
        self._store = None
        self._ns_dir = _object_store_ns_dir(validated_prefix)
        self._l1 = l1_store
        if scheme == "memory":
            self._state = (
                shared_state if shared_state is not None else _MemoryState(capacity=capacity, clock=self._clock)
            )
        elif scheme == "shm":
            from vertebra._vertebra import ShmCache

            segment, shm_params = _parse_shm_url(url)
            effective_capacity = shm_params.get("capacity", capacity)
            req_max_value = max_value_bytes if max_value_bytes is not None else shm_params.get("max_value_bytes")
            req_arena = arena_bytes if arena_bytes is not None else shm_params.get("arena_bytes")
            resolved_max_value, resolved_arena = _validate_shm_config(
                max_value_bytes=req_max_value,
                arena_bytes=req_arena,
                capacity=effective_capacity,
            )
            if effective_capacity > _SHM_MAX_CAPACITY:
                msg = f"capacity must be between 1 and {_SHM_MAX_CAPACITY} for shm:// stores"
                raise ValueError(msg)
            self._capacity = effective_capacity
            self._shm_name = segment
            self._shm = ShmCache(
                segment,
                capacity_bytes=max(65536, effective_capacity * 1024),
                max_entries=effective_capacity,
                max_value_bytes=resolved_max_value,
                arena_bytes=resolved_arena,
            )
            self._shm_max_value_bytes = self._shm.max_value_bytes
            self._shm_arena_bytes = self._shm.arena_bytes
            if req_max_value is not None and self._shm_max_value_bytes < resolved_max_value:
                _logger.warning(
                    "shm cache segment %r already exists with max_value_bytes=%d; the requested %d "
                    "does not apply and larger values are not stored",
                    segment,
                    self._shm_max_value_bytes,
                    resolved_max_value,
                )
        return scheme, validated_prefix

    @property
    def key_prefix(self) -> str:
        """Return the validated prefix this store prepends to every logical key."""
        return self._key_prefix

    @property
    def scheme(self) -> str:
        """Return the URL scheme of the backing tier, such as ``memory`` or ``redis``."""
        return self._scheme

    def _stats_snapshot(self) -> CacheStats:
        if self._state is not None:
            return self._state.stats()
        if self._shm is not None:
            raw = self._shm.stats()
            return CacheStats(
                hits=raw.hits,
                misses=raw.misses,
                evictions=raw.evictions,
                expirations=raw.expirations,
                size=0,
                capacity=self._capacity,
            )
        return CacheStats(
            hits=self._hits,
            misses=self._misses,
            evictions=0,
            expirations=self._expirations,
            size=0,
            capacity=self._capacity,
        )

    def _effective_ttl(self, ttl: float | None) -> float | None:
        return self._default_ttl if ttl is None else ttl

    def _driver_key(self, key: str) -> str:
        return f"{self._key_prefix}{key}"

    def _check_capped(self, maxlen: int | None = None) -> None:
        if maxlen is not None and maxlen < 1:
            raise ValueError("maxlen must be at least 1")
        if self._shm is not None:
            raise ValueError(_CAPPED_SCHEME_ERROR)

    def _record_hit(self) -> None:
        if self._state is not None:
            self._state.record_hit()
        else:
            self._hits += 1

    def _incr_shm(self, key: str, delta: int) -> int:
        assert self._shm is not None
        dkey = _encode_shm_key(self._key_prefix, key)
        while True:
            existing = self._shm.get(dkey)
            if existing is not None:
                _parse_int_bytes(existing, key)
                return int(self._shm.incr(dkey, delta))
            if self._default_ttl is not None and self._default_ttl <= 0:
                return delta
            if self._default_ttl is None:
                return int(self._shm.incr(dkey, delta))
            encoded = str(delta).encode("utf-8")
            if self._shm.add(dkey, encoded, ttl=self._default_ttl):
                return delta


class SyncCacheStore(_BaseCacheStore):
    """Framework-neutral synchronous cache store supporting memory, SHM, Valkey, Redis, and object storage."""

    __slots__ = ()

    _driver: SyncValkeyDriver | SyncRedisDriver | None
    _store: SyncObjectStore | None
    _l1: SyncCacheStore | None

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
        _clock: Callable[[], float] | None = None,
    ) -> None:
        """Initialize a synchronous cache store for the configured backend URL and optional L1 tier.

        Args:
            url: Backend URL (``memory://``, ``shm://``, ``valkey(s)://``, ``redis(s)://``,
                ``s3://``, ``gs://``, ``az://``, ``r2://``, ``oci://``, or ``file://``). A ``shm://``
                URL accepts ``capacity``, ``max_value_bytes``, and ``arena_bytes`` query values; a
                ``capacity`` query value replaces the ``capacity`` argument.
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
            _clock: Optional injectable clock callable returning seconds as ``float``.

        Raises:
            ValueError: When ``url``, ``l1_url``, ``capacity``, ``key_prefix``, or SHM size bounds are invalid.
            MissingDependencyError: When required optional native modules are unavailable.
        """
        scheme, validated_prefix = self._init_common(
            url=url,
            l1_url=l1_url,
            capacity=capacity,
            default_ttl=default_ttl,
            key_prefix=key_prefix,
            clock=_clock,
            max_value_bytes=max_value_bytes,
            arena_bytes=arena_bytes,
        )
        if scheme in _VALKEY_SCHEMES:
            ensure_module("vertebra._valkey", package="vertebra-core[valkey]", extra="valkey")
            from vertebra.db.adapters.valkey import SyncValkeyDriver, ValkeyConfig

            self._driver = SyncValkeyDriver(ValkeyConfig(url=url))
        elif scheme in _REDIS_SCHEMES:
            ensure_module("vertebra._redis", package="vertebra-core[redis]", extra="redis")
            from vertebra.db.adapters.redis import RedisConfig, SyncRedisDriver

            self._driver = SyncRedisDriver(RedisConfig(url=url))
        elif scheme in _OBJECT_SCHEMES:
            ensure_module("vertebra._storage", package="vertebra-core[storage]", extra="storage")
            from vertebra.storage import SyncObjectStore

            self._store = SyncObjectStore(url)

        if l1_url is not None:
            self._l1 = SyncCacheStore(
                l1_url,
                capacity=capacity,
                default_ttl=default_ttl,
                key_prefix=validated_prefix,
                max_value_bytes=max_value_bytes,
                arena_bytes=arena_bytes,
                _clock=_clock,
            )

    def get(self, key: str) -> bytes | None:
        """Retrieve cached bytes for ``key`` or return ``None`` on miss or expiration."""
        if self._l1 is not None:
            l1_val = self._l1.get(key)
            if l1_val is not None:
                self._record_hit()
                return l1_val

        hit = self._get_l2_with_ttl(key)
        if hit is None:
            if self._scheme != "memory":
                self._misses += 1
            return None

        value, remaining_ttl = hit
        if self._scheme != "memory":
            self._hits += 1
        if self._l1 is not None and (self._l1._scheme != "shm" or len(value) <= self._l1._shm_max_value_bytes):
            self._l1.set(key, value, ttl=remaining_ttl)
        return value

    def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
        """Store ``value`` under ``key`` with an optional TTL in seconds."""
        effective_ttl = self._effective_ttl(ttl)
        if effective_ttl is not None and effective_ttl <= 0:
            self.delete(key)
            return

        if self._l1 is not None:
            if self._l1._scheme == "shm" and len(value) > self._l1._shm_max_value_bytes:
                self._l1.delete(key)
            else:
                self._l1.set(key, value, ttl=ttl)

        if self._state is not None:
            self._state.set(key, value, effective_ttl)
            return
        if self._shm is not None:
            shm_key = _encode_shm_key(self._key_prefix, key)
            if len(value) > self._shm_max_value_bytes:
                self._shm.delete(shm_key)
            else:
                self._shm.set(shm_key, value, ttl=effective_ttl)
            return
        if self._driver is not None:
            dkey = self._driver_key(key)
            if effective_ttl is not None:
                self._driver.set(dkey, value, px=_resolve_px_ms(effective_ttl))
            else:
                self._driver.set(dkey, value)
            return
        if self._store is not None:
            self._store_put(key, value, effective_ttl)

    def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        """Store ``value`` only if ``key`` is absent or expired, returning True when inserted."""
        effective_ttl = self._effective_ttl(ttl)
        added = self._add_l2(key, value, effective_ttl)
        if added and self._l1 is not None:
            if (
                effective_ttl is not None
                and effective_ttl <= 0
                or self._l1._scheme == "shm"
                and len(value) > self._l1._shm_max_value_bytes
            ):
                self._l1.delete(key)
            else:
                self._l1.set(key, value, ttl=ttl)
        return added

    def delete(self, key: str) -> bool:
        """Delete ``key`` from L1 and L2, returning True if a live entry was removed."""
        removed_l1 = self._l1.delete(key) if self._l1 is not None else False
        removed_l2 = self._delete_l2(key)
        return removed_l2 or removed_l1

    def has(self, key: str) -> bool:
        """Return True if ``key`` exists and has not expired."""
        if self._l1 is not None and self._l1.has(key):
            return True
        if self._state is not None:
            return self._state.has(key)
        if self._shm is not None:
            return bool(self._shm.has_key(_encode_shm_key(self._key_prefix, key)))
        if self._driver is not None:
            return bool(self._driver.execute_command("EXISTS", self._driver_key(key)))
        if self._store is not None:
            return self._store_get(key) is not None
        return False

    def touch(self, key: str, *, ttl: float | None = None) -> bool:
        """Refresh the expiration timestamp for ``key``, returning True if a live key existed."""
        effective_ttl = self._effective_ttl(ttl)
        if self._l1 is not None:
            self._l1.touch(key, ttl=ttl)
        if self._state is not None:
            return self._state.touch(key, effective_ttl)
        if self._shm is not None:
            shm_key = _encode_shm_key(self._key_prefix, key)
            if effective_ttl is not None and effective_ttl <= 0:
                return bool(self._shm.delete(shm_key))
            return bool(self._shm.touch(shm_key, ttl=effective_ttl))
        if self._driver is not None:
            dkey = self._driver_key(key)
            if effective_ttl is not None and effective_ttl <= 0:
                return bool(self._driver.delete(dkey))
            if effective_ttl is not None:
                return bool(self._driver.execute_command("PEXPIRE", dkey, _resolve_px_ms(effective_ttl)))
            if not self._driver.execute_command("EXISTS", dkey):
                return False
            self._driver.execute_command("PERSIST", dkey)
            return True
        if self._store is not None:
            found = self._store_get(key)
            if found is None:
                return False
            _, payload = found
            if effective_ttl is not None and effective_ttl <= 0:
                self._store.delete(_object_store_key(self._ns_dir, key))
                return True
            self._store_put(key, payload, effective_ttl)
            return True
        return False

    def incr(self, key: str, delta: int = 1) -> int:
        """Increment an integer value stored at ``key`` or initialize missing keys to ``delta``."""
        new_val, remaining_ttl = self._incr_l2(key, delta)
        if self._l1 is not None:
            encoded = str(new_val).encode("utf-8")
            if (
                remaining_ttl is not None
                and remaining_ttl <= 0
                or self._l1._scheme == "shm"
                and len(encoded) > self._l1._shm_max_value_bytes
            ):
                self._l1.delete(key)
            else:
                self._l1.set(key, encoded, ttl=remaining_ttl)
        return new_val

    def get_many(self, keys: Sequence[str]) -> dict[str, bytes]:
        """Retrieve all live entries among ``keys`` as a key-to-bytes dictionary.

        A Valkey or Redis store without an L1 tier sends every ``GET`` in one
        pipelined round trip.

        Raises:
            Exception: The error a ``GET`` reply carries.
        """
        result: dict[str, bytes] = {}
        if self._l1 is None and self._driver is not None:
            unique_keys = list(dict.fromkeys(keys))
            if not unique_keys:
                return result
            replies = self._driver.execute_pipeline([("GET", self._driver_key(key)) for key in unique_keys])
            for key, reply in zip(unique_keys, replies, strict=True):
                if isinstance(reply, Exception):
                    raise reply
                if reply is None:
                    self._misses += 1
                else:
                    self._hits += 1
                    result[key] = bytes(reply)
            return result
        for key in keys:
            val = self.get(key)
            if val is not None:
                result[key] = val
        return result

    def set_many(self, entries: Mapping[str, bytes], *, ttl: float | None = None) -> None:
        """Store multiple ``key -> value`` pairs with an optional shared TTL."""
        for key, value in entries.items():
            self.set(key, value, ttl=ttl)

    def delete_many(self, keys: Sequence[str]) -> int:
        """Delete all ``keys`` from the cache and return the count of live keys removed."""
        unique_keys = list(dict.fromkeys(keys))
        if not unique_keys:
            return 0
        if self._l1 is None and self._driver is not None:
            dkeys = [self._driver_key(key) for key in unique_keys]
            return int(self._driver.unlink(*dkeys))
        removed = 0
        for key in unique_keys:
            if self.delete(key):
                removed += 1
        return removed

    def delete_prefix(self, prefix: str) -> int:
        """Delete all keys matching ``key_prefix + prefix`` and return the count removed."""
        if self._l1 is not None:
            self._l1.delete_prefix(prefix)
        if self._state is not None:
            return self._state.delete_prefix(prefix)
        if self._shm is not None:
            pattern = self._shm_ns_prefix + prefix.encode("utf-8")
            if len(pattern) > _SHM_MAX_KEY_BYTES:
                return 0
            return int(self._shm.invalidate_prefix(pattern))
        if self._driver is not None:
            full_prefix = self._driver_key(prefix)
            match = f"{_escape_redis_glob(full_prefix)}*"
            cursor = 0
            removed = 0
            while True:
                cursor, batch = self._driver.scan(cursor, match=match, count=500)
                matched = [item for item in batch if item.startswith(full_prefix)]
                if matched:
                    removed += int(self._driver.unlink(*matched))
                if cursor == 0:
                    break
            return removed
        if self._store is not None:
            return self._store_delete_prefix(prefix)
        return 0

    def clear(self) -> None:
        """Clear all keys within this store's ``key_prefix`` namespace."""
        if self._l1 is not None:
            self._l1.clear()
        if self._state is not None:
            self._state.clear()
            return
        if self._shm is not None:
            self._shm.invalidate_prefix(self._shm_ns_prefix)
            return
        if self._driver is not None:
            self.delete_prefix("")
            return
        if self._store is not None:
            self._store_delete_prefix("")

    def append_capped(
        self, key: str, value: bytes, *, maxlen: int, ttl: float | None = None, channel: str | None = None
    ) -> int:
        """Append ``value`` to the bounded log at ``key`` in one atomic step.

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
        self._check_capped(maxlen)
        effective_ttl = self._effective_ttl(ttl)
        if effective_ttl is not None and effective_ttl <= 0:
            return 0
        if self._state is not None:
            return self._state.append_capped(key, value, maxlen, effective_ttl)
        if self._driver is not None:
            px = _resolve_px_ms(effective_ttl) if effective_ttl is not None else 0
            return int(
                self._driver.eval_script(
                    _APPEND_CAPPED_SCRIPT,
                    _capped_driver_keys(self._driver_key(key)),
                    (value, maxlen, px, channel or ""),
                )
            )
        return self._store_append_capped(key, value, maxlen, effective_ttl)

    def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Return the last sequence of the log at ``key`` and its retained entries, oldest first.

        A missing log returns ``(0, [])``. The first retained sequence is
        ``last_seq - len(entries) + 1``.

        Raises:
            ValueError: If the store is ``shm://``.
        """
        self._check_capped()
        if self._state is not None:
            return self._state.read_capped(key)
        if self._driver is not None:
            reply = self._driver.eval_script(_READ_CAPPED_SCRIPT, _capped_driver_keys(self._driver_key(key)), ())
            return _decode_capped_reply(reply)
        return self._store_read_capped(key)

    def delete_capped(self, key: str) -> bool:
        """Delete the log at ``key`` and its sequence, returning whether the log existed.

        Raises:
            ValueError: If the store is ``shm://``.
        """
        self._check_capped()
        if self._state is not None:
            return self._state.delete_capped(key)
        if self._driver is not None:
            log_key, seq_key = _capped_driver_keys(self._driver_key(key))
            return bool(self._driver.execute_command("DEL", log_key, seq_key))
        return self._store_delete_capped(key)

    def stats(self) -> CacheStats:
        """Return a snapshot of hit, miss, eviction, expiration, size, and capacity metrics."""
        return self._stats_snapshot()

    def close(self) -> None:
        """Release underlying backend connections or shared-memory handles."""
        if self._l1 is not None:
            self._l1.close()
        if self._shm is not None:
            self._shm.close()
        if self._driver is not None:
            self._driver.close()
        if self._store is not None:
            self._store.close()

    def _get_l2_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        if self._state is not None:
            hit = self._state.get_with_expiry(key, record_stats=True)
            if hit is None:
                return None
            value, expires_at = hit
            remaining = max(0.0, expires_at - self._clock()) if expires_at is not None else None
            return value, remaining
        if self._shm is not None:
            raw = self._shm.get(_encode_shm_key(self._key_prefix, key))
            return (raw, None) if raw is not None else None
        if self._driver is not None:
            dkey = self._driver_key(key)
            raw = self._driver.get(dkey)
            if raw is None:
                return None
            remaining = None
            if self._l1 is not None:
                pttl_ms = self._driver.pttl(dkey)
                if pttl_ms > 0:
                    remaining = pttl_ms / 1000.0
            return raw, remaining
        if self._store is not None:
            found = self._store_get(key)
            if found is None:
                return None
            deadline, payload = found
            remaining = max(0.0, deadline - self._clock()) if deadline is not None else None
            return payload, remaining
        return None

    def _add_l2(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        if self._state is not None:
            return self._state.add(key, value, effective_ttl)
        if self._shm is not None:
            shm_key = _encode_shm_key(self._key_prefix, key)
            if effective_ttl is not None and effective_ttl <= 0:
                return not self._shm.has_key(shm_key)
            if len(value) > self._shm_max_value_bytes:
                return False
            return bool(self._shm.add(shm_key, value, ttl=effective_ttl))
        if self._driver is not None:
            dkey = self._driver_key(key)
            if effective_ttl is not None and effective_ttl <= 0:
                return not bool(self._driver.execute_command("EXISTS", dkey))
            if effective_ttl is not None:
                res = self._driver.execute_command("SET", dkey, value, "PX", _resolve_px_ms(effective_ttl), "NX")
            else:
                res = self._driver.execute_command("SET", dkey, value, "NX")
            return res is not None and res is not False
        if self._store is not None:
            if effective_ttl is not None and effective_ttl <= 0:
                return self._store_get(key) is None
            deadline = (self._clock() + effective_ttl) if effective_ttl is not None else None
            return self._store_create(key, _encode_envelope(value, deadline))
        return False

    def _delete_l2(self, key: str) -> bool:
        if self._state is not None:
            return self._state.delete(key)
        if self._shm is not None:
            return bool(self._shm.delete(_encode_shm_key(self._key_prefix, key)))
        if self._driver is not None:
            return bool(self._driver.delete(self._driver_key(key)))
        if self._store is not None:
            existed = self._store_get(key) is not None
            if existed:
                self._store.delete(_object_store_key(self._ns_dir, key))
            return existed
        return False

    def _incr_l2(self, key: str, delta: int) -> tuple[int, float | None]:
        if self._state is not None:
            new_val, expires_at = self._state.incr(key, delta, self._default_ttl)
            remaining = max(0.0, expires_at - self._clock()) if expires_at is not None else None
            return new_val, remaining
        if self._shm is not None:
            return self._incr_shm(key, delta), self._default_ttl
        if self._driver is not None:
            return self._incr_driver(key, delta), self._default_ttl
        if self._store is not None:
            return self._incr_store(key, delta)
        return delta, self._default_ttl

    def _incr_driver(self, key: str, delta: int) -> int:
        assert self._driver is not None
        dkey = self._driver_key(key)
        if self._default_ttl is not None and self._default_ttl > 0:
            created = self._driver.execute_command(
                "SET", dkey, str(delta).encode("utf-8"), "PX", _resolve_px_ms(self._default_ttl), "NX"
            )
            if created is not None and created is not False:
                return delta
        elif self._default_ttl is not None and self._default_ttl <= 0:
            existing = self._driver.get(dkey)
            if existing is None:
                return delta
            _parse_int_bytes(existing, key)
        try:
            return int(self._driver.execute_command("INCRBY", dkey, delta))
        except Exception as exc:
            if _is_redis_int_error(exc):
                msg = f"Cache value for key {key!r} is not a valid integer"
                raise ValueError(msg) from exc
            raise

    def _incr_store(self, key: str, delta: int) -> tuple[int, float | None]:
        assert self._store is not None
        found = self._store_get(key)
        if found is None:
            if self._default_ttl is not None and self._default_ttl <= 0:
                return delta, None
            self._store_put(key, str(delta).encode("utf-8"), self._default_ttl)
            return delta, self._default_ttl
        deadline, payload = found
        cur = _parse_int_bytes(payload, key)
        new_val = cur + delta
        self._store_put_deadline(key, str(new_val).encode("utf-8"), deadline)
        remaining = max(0.0, deadline - self._clock()) if deadline is not None else None
        return new_val, remaining

    def _store_get(self, key: str) -> tuple[float | None, bytes] | None:
        """Return ``(deadline, payload)`` for a live object, treating an expired one as missing.

        The read path never deletes: an expired object stays until a conditional create
        reclaims it, so a concurrent writer's fresh object is never removed.
        """
        found = self._store_get_any(key)
        if found is None:
            return None
        deadline, payload = found
        if deadline is not None and self._clock() >= deadline:
            self._expirations += 1
            return None
        return deadline, payload

    def _store_get_any(self, key: str) -> tuple[float | None, bytes] | None:
        """Return ``(deadline, payload)`` for ``key`` whether or not its deadline has passed."""
        assert self._store is not None
        try:
            raw = self._store.get(_object_store_key(self._ns_dir, key))
        except FileNotFoundError:
            return None
        return _decode_envelope(raw)

    def _store_put(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        deadline = (self._clock() + effective_ttl) if effective_ttl is not None else None
        self._store_put_deadline(key, value, deadline)

    def _store_put_deadline(self, key: str, value: bytes, deadline: float | None) -> None:
        assert self._store is not None
        store_key = _object_store_key(self._ns_dir, key)
        self._store.put(store_key, _encode_envelope(value, deadline))

    def _store_create(self, key: str, envelope: bytes) -> bool:
        """Create ``key`` only when absent or expired, returning whether this call created it.

        An existing object is replaced only through an ``if_match`` put against the ETag of
        the expired version that was read, so of two writers reclaiming one expired object
        exactly one succeeds and the other's fresh object is never overwritten or deleted.
        """
        assert self._store is not None
        store_key = _object_store_key(self._ns_dir, key)
        for _ in range(2):
            try:
                self._store.put(store_key, envelope, if_not_exists=True)
            except FileExistsError:
                pass
            else:
                return True
            try:
                etag = self._store.head(store_key).etag
                raw = self._store.get(store_key)
            except FileNotFoundError:
                continue
            deadline, _ = _decode_envelope(raw)
            if etag is None or deadline is None or self._clock() < deadline:
                return False
            try:
                self._store.put(store_key, envelope, if_match=etag)
            except (PreconditionError, FileNotFoundError, FileExistsError):
                return False
            return True
        return False

    def _store_capped_head(self, key: str) -> tuple[int, int] | None:
        found = self._store_get(_capped_head_key(key))
        return None if found is None else _decode_capped_head(found[1])

    def _store_capped_top(self, key: str, head_seq: int) -> int:
        top = head_seq
        for _ in range(_CAPPED_PROBES):
            if self._store_get(_capped_slot_key(key, top + 1)) is None:
                break
            top += 1
        return top

    def _store_append_capped(self, key: str, value: bytes, maxlen: int, effective_ttl: float | None) -> int:
        deadline = (self._clock() + effective_ttl) if effective_ttl is not None else None
        head = self._store_capped_head(key)
        seq = head[0] + 1 if head is not None else 1
        envelope = _encode_envelope(value, deadline)
        for _ in range(_CAPPED_PROBES):
            if self._store_create(_capped_slot_key(key, seq), envelope):
                break
            seq += 1
        else:
            raise RuntimeError(f"capped log {key!r} found no free slot after {_CAPPED_PROBES} probes")
        self._store_put_deadline(_capped_head_key(key), f"{seq}:{maxlen}".encode("ascii"), deadline)
        if seq > maxlen:
            self._store_delete(_capped_slot_key(key, seq - maxlen))
        return seq

    def _store_read_capped(self, key: str) -> tuple[int, list[bytes]]:
        head = self._store_capped_head(key)
        if head is None:
            return 0, []
        last = self._store_capped_top(key, head[0])
        entries: list[bytes] = []
        for seq in range(last, max(0, last - head[1]), -1):
            found = self._store_get_any(_capped_slot_key(key, seq))
            if found is None:
                break
            entries.append(found[1])
        entries.reverse()
        return last, entries

    def _store_delete_capped(self, key: str) -> bool:
        head = self._store_capped_head(key)
        if head is None:
            return False
        last = self._store_capped_top(key, head[0])
        for seq in range(max(1, last - head[1] + 1), last + 1):
            self._store_delete(_capped_slot_key(key, seq))
        self._store_delete(_capped_head_key(key))
        return True

    def _store_delete(self, key: str) -> None:
        """Delete the object behind ``key`` regardless of its deadline."""
        assert self._store is not None
        self._store.delete(_object_store_key(self._ns_dir, key))

    def _store_delete_prefix(self, prefix: str) -> int:
        assert self._store is not None
        prefix_hex = prefix.encode("utf-8").hex()
        cursor: str | None = None
        removed = 0
        while True:
            items, cursor = self._store.list_page(f"{self._ns_dir}/", cursor=cursor, limit=1000)
            for item in items:
                item_hex = _object_store_item_hex(self._ns_dir, item.path)
                if item_hex is not None and item_hex.startswith(prefix_hex):
                    self._store.delete(item.path)
                    removed += 1
            if cursor is None:
                break
        return removed
