"""Shared time, text validation, base64url, entropy, expiry heap, and store primitives for security and auth."""

import base64
import binascii
import heapq
import logging
import math
import uuid
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from typing import Any, Final, TypeGuard

from vertebra.utils.module_loader import import_string

__all__ = (
    "AMORTIZED_PRUNE_LIMIT",
    "ASCII_CONTROL_LIMIT",
    "ASCII_DELETE",
    "MAX_SECURITY_EPOCH",
    "ExpiryHeap",
    "aware_utc",
    "decode_b64url",
    "encode_b64url",
    "is_finite_numeric",
    "is_strict_claim_text",
    "is_strict_text",
    "new_event_id",
    "new_id",
    "read_entropy",
    "resolve_sqlspec_store",
    "utc_now",
    "valid_security_epoch",
)

ASCII_CONTROL_LIMIT: Final = 0x20
ASCII_DELETE: Final = 0x7F
MAX_SECURITY_EPOCH: Final = 9_223_372_036_854_775_807
_BASE64URL_CHARS: Final = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_")
AMORTIZED_PRUNE_LIMIT = 16


class ExpiryHeap[K, T: (datetime, float)]:
    """Min-heap tracking ``(expires_at, key)`` deadlines with lazy stale-entry skipping."""

    __slots__ = ("_heap",)

    def __init__(self) -> None:
        self._heap: list[tuple[Any, Any]] = []

    def __len__(self) -> int:
        """Return the number of queued deadline entries including stale ones."""
        return len(self._heap)

    def push(self, expires_at: T, key: K) -> None:
        """Push an expiration deadline for ``key``."""
        heapq.heappush(self._heap, (expires_at, key))

    def prune(
        self,
        now: T,
        *,
        get_expiry: Callable[[K], T | None],
        remove: Callable[[K], Any],
        limit: int | None = None,
    ) -> int:
        """Pop expired heap heads up to ``limit`` (unbounded when None) and return removed live count."""
        removed = 0
        steps = 0
        heap = self._heap
        while heap and heap[0][0] <= now:
            if limit is not None and steps >= limit:
                break
            steps += 1
            exp, key = heapq.heappop(heap)
            current = get_expiry(key)
            if current is not None and current == exp:
                remove(key)
                removed += 1
        return removed

    def pop_live(
        self,
        *,
        get_expiry: Callable[[K], T | None],
        remove: Callable[[K], Any],
    ) -> bool:
        """Evict the earliest-expiring live entry from the heap, returning True if evicted."""
        heap = self._heap
        while heap:
            exp, key = heapq.heappop(heap)
            current = get_expiry(key)
            if current is not None and current == exp:
                remove(key)
                return True
        return False

    def compact_if_needed(self, live_count: int, live_items: Callable[[], Iterable[tuple[T, K]]]) -> None:
        """Rebuild the heap from live items when stale entries exceed ``2 * live_count + 64``."""
        if live_count == 0:
            self._heap.clear()
        elif len(self._heap) > 2 * live_count + 64:
            self._heap = list(live_items())
            heapq.heapify(self._heap)

    def put(
        self,
        key: K,
        expires_at: T,
        *,
        now: T,
        max_size: int,
        already_present: bool,
        live_count: Callable[[], int],
        get_expiry: Callable[[K], T | None],
        remove: Callable[[K], Any],
        store: Callable[[], None],
        live_items: Callable[[], Iterable[tuple[T, K]]],
    ) -> None:
        """Prune expired entries, evict earliest live entries down to ``max_size``, store, and compact."""
        self.prune(now, get_expiry=get_expiry, remove=remove)
        if not already_present:
            while live_count() >= max_size and self.pop_live(get_expiry=get_expiry, remove=remove):
                pass
        store()
        self.push(expires_at, key)
        self.compact_if_needed(live_count(), live_items)


def resolve_sqlspec_store(config: Any, *, table_name: str) -> Any:
    """Resolve and instantiate a SQLSpec-backed table store for ``config`` and ``table_name``."""
    resolve_factory = import_string("vertebra.framework.stores.resolve_store_factory")
    try:
        store_factory: Any = resolve_factory("sqlspec")
    except LookupError:
        store_factory = import_string("vertebra.extensions.sqlspec.store.SQLSpecStore")
    return store_factory(config, table_name=table_name)


def is_strict_text(
    value: object,
    *,
    max_bytes: int | None = None,
    allow_del: bool = False,
) -> TypeGuard[str]:
    """Return True when ``value`` is non-empty trimmed text without ASCII control characters."""
    if type(value) is not str or not value or value != value.strip():
        return False
    if max_bytes is not None and len(value.encode("utf-8")) > max_bytes:
        return False
    return all(ord(ch) >= ASCII_CONTROL_LIMIT and (allow_del or ord(ch) != ASCII_DELETE) for ch in value)


def is_strict_claim_text(value: object) -> TypeGuard[str]:
    """Require nonempty control-free text without any whitespace characters."""
    return is_strict_text(value) and not any(ch.isspace() for ch in value)


def is_finite_numeric(value: object) -> TypeGuard[int | float]:
    """Return True when ``value`` is a finite ``int`` or ``float`` (excluding ``bool``)."""
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return True
    return isinstance(value, float) and math.isfinite(value)


def valid_security_epoch(value: object) -> TypeGuard[int]:
    """Return True when ``value`` is a non-negative 64-bit signed integer (excluding bool)."""
    return type(value) is int and 0 <= value <= MAX_SECURITY_EPOCH


def utc_now() -> datetime:
    """Return the current timezone-aware UTC timestamp."""
    return datetime.now(UTC)


def aware_utc(value: datetime, *, message: str = "Timestamp must be timezone-aware") -> datetime:
    """Validate that ``value`` is timezone-aware and convert it to UTC."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(message)
    return value.astimezone(UTC)


def new_event_id() -> str:
    """Return a fresh hexadecimal identifier for security events or tokens."""
    return uuid.uuid4().hex


def new_id(prefix: str) -> str:
    """Return a fresh prefixed hexadecimal identifier."""
    return f"{prefix}{uuid.uuid4().hex}"


def encode_b64url(data: bytes) -> str:
    """Encode unpadded URL-safe base64."""
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def decode_b64url(
    value: object,
    *,
    expected_bytes: int | None = None,
    expected_chars: int | None = None,
    max_length: int | None = None,
) -> bytes | None:
    """Accept only canonical unpadded URL-safe base64 matching optional size bounds."""
    if type(value) is not str or not value:
        return None
    if expected_chars is not None and len(value) != expected_chars:
        return None
    if max_length is not None and len(value) > max_length:
        return None
    if not _BASE64URL_CHARS.issuperset(value):
        return None
    try:
        decoded = base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
    except (binascii.Error, ValueError):
        return None
    if expected_bytes is not None and len(decoded) != expected_bytes:
        return None
    return decoded if encode_b64url(decoded) == value else None


def read_entropy(
    entropy: Callable[[int], bytes],
    length: int,
    *,
    error_cls: type[Exception],
    error_message: str | None = None,
    require_exact_bytes: bool = False,
    logger: logging.Logger | None = None,
    log_message: str | None = None,
) -> bytes:
    """Read ``length`` bytes from ``entropy`` and translate failures into ``error_cls``."""
    try:
        raw = entropy(length)
    except Exception as exc:
        if logger is not None and log_message is not None:
            logger.exception(log_message)
            raise error_cls from None
        raise (error_cls(error_message) if error_message is not None else error_cls) from exc
    if (require_exact_bytes and type(raw) is not bytes) or len(raw) != length:
        if error_message is not None:
            raise error_cls(error_message)
        raise error_cls
    return raw
