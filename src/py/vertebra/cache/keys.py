"""Key encoding, URL validation, envelope framing, Redis Lua script, and relative prefix helpers for ``vertebra.cache``."""

import hashlib
import math
import re
from typing import Any
from urllib.parse import parse_qs, parse_qsl, urlencode, urlsplit

from vertebra.utils.serializers import decode_msgpack, encode_msgpack_into

__all__ = (
    "_capped_driver_keys",
    "_capped_head_key",
    "_capped_slot_key",
    "_decode_capped_head",
    "_decode_capped_reply",
    "_decode_envelope",
    "_encode_envelope",
    "_encode_shm_key",
    "_escape_redis_glob",
    "_escape_sql_like",
    "_is_redis_int_error",
    "_object_store_item_hex",
    "_object_store_key",
    "_object_store_ns_dir",
    "_parse_int_bytes",
    "_parse_shm_url",
    "_parse_sql_url",
    "_resolve_px_ms",
    "_validate_key_prefix",
    "_validate_shm_config",
    "_validate_sql_table",
    "parse_url_scheme",
    "resolve_relative_key_prefix",
)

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
_ENVELOPE_MAGIC_VIEW = memoryview(_ENVELOPE_MAGIC)
_VALKEY_SCHEMES = frozenset({"valkey", "valkeys"})
_REDIS_SCHEMES = frozenset({"redis", "rediss"})
_OBJECT_SCHEMES = frozenset({"s3", "gs", "az", "r2", "oci", "file"})
_SQL_SCHEMES = frozenset(
    {"sqlite", "sqlite3", "postgres", "postgresql", "mysql", "mariadb", "mssql", "oracle", "duckdb"}
)
_SUPPORTED_SCHEMES = frozenset({"memory", "shm"}) | _VALKEY_SCHEMES | _REDIS_SCHEMES | _OBJECT_SCHEMES | _SQL_SCHEMES
_WILDCARD_CHARS = frozenset({"*", "?", "["})
_CAPPED_PROBES = 1024
_CAPPED_SCHEME_ERROR = "capped append requires a memory, redis, valkey, object-storage, or sql cache URL"
_DEFAULT_SQL_TABLE = "vtb_cache_entries"
_SQL_TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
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
_INCR_EXISTING_SCRIPT = (
    "if redis.call('EXISTS', KEYS[1]) == 0 then return false end; "
    "local v = redis.call('INCRBY', KEYS[1], ARGV[1]); "
    "local p = redis.call('PTTL', KEYS[1]); "
    "return {v, p}"
)


def parse_url_scheme(url: str) -> str:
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


def _escape_sql_like(text: str) -> str:
    r"""Escape ``\\``, ``%``, and ``_`` metacharacters for SQL ``LIKE ... ESCAPE '\\'``."""
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _validate_sql_table(table: str) -> str:
    """Validate that a SQL cache table name is a safe bare SQL identifier."""
    if not _SQL_TABLE_RE.fullmatch(table):
        msg = f"Invalid SQL cache table name: {table!r}"
        raise ValueError(msg)
    return table


def _parse_sql_url(url: str) -> tuple[str, str]:
    """Extract the driver URL and validated ``table`` query parameter from a SQL cache URL."""
    base, q_sep, rest = url.partition("?")
    if not q_sep:
        return url, _DEFAULT_SQL_TABLE
    query_part, frag_sep, frag_part = rest.partition("#")
    if not query_part:
        return url, _DEFAULT_SQL_TABLE
    table: str | None = None
    remaining: list[tuple[str, str]] = []
    for key, val in parse_qsl(query_part, keep_blank_values=True):
        if key == "table":
            if table is not None:
                msg = f"Duplicate SQL cache 'table' query parameter in {url!r}"
                raise ValueError(msg)
            table = _validate_sql_table(val)
        else:
            remaining.append((key, val))
    if table is None:
        return url, _DEFAULT_SQL_TABLE
    cleaned_query = urlencode(remaining, doseq=True)
    query_suffix = f"?{cleaned_query}" if cleaned_query else ""
    driver_url = f"{base}{query_suffix}{frag_sep}{frag_part}"
    return driver_url, table


def _resolve_px_ms(ttl: float) -> int:
    """Convert a positive TTL in seconds to millisecond ``PX`` precision."""
    return max(1, math.ceil(ttl * 1000))


def _parse_int_bytes(raw: bytes, key: str) -> int:
    """Strictly parse UTF-8 ASCII integer bytes or raise ``ValueError``."""
    try:
        decoded = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        msg = f"Cache value for key {key!r} is not valid UTF-8 integer bytes"
        raise ValueError(msg) from exc
    if not decoded.isascii():
        msg = f"Cache value for key {key!r} is not a valid integer"
        raise ValueError(msg)
    text = decoded.strip(" \t\n\r\f")
    if not text or "_" in text or text[0].isspace() or text[-1].isspace():
        msg = f"Cache value for key {key!r} is not a valid integer"
        raise ValueError(msg)
    return int(text, 10)


def _is_redis_int_error(exc: Exception) -> bool:
    """Return True when a Redis/Valkey exception reports a non-integer value."""
    msg = str(exc).lower()
    return "not an integer" in msg or "out of range" in msg or "wrongtype" in msg


def _encode_envelope(value: bytes, deadline: float | None) -> bytes:
    """Encode an object-storage cache payload and optional deadline using centralized msgpack."""
    buf = bytearray(_ENVELOPE_MAGIC)
    encode_msgpack_into((deadline, value), buf, len(_ENVELOPE_MAGIC))
    return bytes(buf)


def _decode_envelope(raw: bytes | bytearray | memoryview) -> tuple[float | None, bytes]:
    """Decode an object-storage cache envelope into ``(deadline, payload)``."""
    with memoryview(raw) as view:
        magic_len = len(_ENVELOPE_MAGIC)
        if len(view) < magic_len or view[:magic_len] != _ENVELOPE_MAGIC_VIEW:
            msg = "Invalid cache object envelope magic or version"
            raise ValueError(msg)
        return decode_msgpack(view[magic_len:], type=tuple[float | None, bytes])


def _capped_driver_keys(driver_key: str) -> tuple[str, str]:
    """Return the log and sequence keys of a capped log, sharing one Redis hash tag."""
    return f"{{{driver_key}}}:log", f"{{{driver_key}}}:seq"


def _capped_slot_key(key: str, seq: int) -> str:
    """Return the object-storage slot key for sequence ``seq`` of capped log ``key``."""
    return f"{key}:capped:{seq}"


def _capped_head_key(key: str) -> str:
    """Return the object-storage head metadata key for capped log ``key``."""
    return f"{key}:capped:h"


def _decode_capped_head(raw: bytes) -> tuple[int, int] | None:
    """Decode ``"<seq>:<maxlen>"`` ASCII head metadata for an object-storage capped log."""
    seq, _, maxlen = raw.decode("ascii", "replace").partition(":")
    return (int(seq), int(maxlen)) if seq.isdigit() and maxlen.isdigit() else None


def _decode_capped_reply(reply: Any) -> tuple[int, list[bytes]]:
    """Decode the ``[last_seq, entries]`` reply of the capped read script."""
    raw_seq, raw_entries = reply
    seq = int(raw_seq.decode("ascii") if isinstance(raw_seq, bytes | bytearray) else raw_seq)
    return seq, [entry.encode("utf-8") if isinstance(entry, str) else bytes(entry) for entry in raw_entries or ()]


def resolve_relative_key_prefix(store: Any, key_prefix: str, *, owns_store: bool) -> str:
    """Return the relative key prefix a cache wrapper should prepend before calling ``store``.

    Args:
        store: Backing ``SyncCacheStore``, ``AsyncCacheStore``, or compatible cache object.
        key_prefix: Logical key prefix requested by the wrapper.
        owns_store: Whether the wrapper constructed ``store`` itself with ``key_prefix``.

    Returns:
        Relative prefix string that avoids duplicating the store's own namespace prefix while
        preserving key isolation when sharing a store configured with an unrelated prefix.
    """
    if owns_store:
        return ""
    raw_store_prefix = getattr(store, "key_prefix", "")
    store_prefix = raw_store_prefix if isinstance(raw_store_prefix, str) else ""
    if store_prefix == key_prefix:
        return ""
    if store_prefix and key_prefix.startswith(store_prefix):
        return key_prefix.removeprefix(store_prefix)
    return key_prefix
