"""Access-token JTI revocation stores and per-subject security epoch stores."""

import hashlib
import logging
import threading
from collections.abc import Callable, Mapping
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

import msgspec

from vertebra.framework.exceptions import ServiceUnavailableException
from vertebra.framework.security.primitives import (
    AMORTIZED_PRUNE_LIMIT,
    MAX_SECURITY_EPOCH,
    ExpiryHeap,
    aware_utc,
    is_strict_text,
    resolve_sqlspec_store,
    utc_now,
    valid_security_epoch,
)
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from vertebra.framework.stores import KeyValueStoreProtocol, TableBackedStoreProtocol

__all__ = (
    "AccessTokenRevocationStore",
    "KVAccessTokenRevocationStore",
    "MemoryAccessTokenRevocationStore",
    "MemorySecurityEpochStore",
    "RevocationUnavailable",
    "RevocationUnavailableError",
    "SQLSpecAccessTokenRevocationStore",
    "SecurityEpochStore",
)


class RevocationUnavailable(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Fail-closed outcome returned when a revocation backend cannot answer a lookup."""

    code: str = "verification_unavailable"
    retry_after: int | None = None


class RevocationUnavailableError(ServiceUnavailableException):
    """HTTP 503 exception raised when an access-token revocation backend is unavailable."""


@runtime_checkable
class AccessTokenRevocationStore(Protocol):
    """Protocol checking whether an individual access-token JTI is revoked for a subject."""

    async def is_access_token_revoked(self, jti: str, *, subject: str) -> bool | Any:
        """Return True if revoked, False if active, or an unavailability sentinel on backend failure."""
        ...


@runtime_checkable
class SecurityEpochStore(Protocol):
    """Protocol tracking monotonically increasing per-subject security epochs."""

    async def current_epoch(self, subject: str) -> int:
        """Return the current authoritative security epoch for ``subject``."""
        ...

    async def bump_epoch(self, subject: str) -> int:
        """Atomically increment and return the new authoritative security epoch for ``subject``."""
        ...


_REVOCATION_SHARD_COUNT = 16


class _RevocationShard:
    """Single lock shard owning a partition of in-memory access-token revocation entries."""

    __slots__ = ("entries", "expiry_heap", "lock")

    def __init__(self) -> None:
        self.entries: dict[tuple[str, str], datetime | None] = {}
        self.expiry_heap: ExpiryHeap[tuple[str, str], datetime] = ExpiryHeap()
        self.lock = threading.Lock()

    def prune_locked(self, now: datetime, *, limit: int | None = None) -> int:
        return self.expiry_heap.prune(
            now,
            get_expiry=self.entries.get,
            remove=self.entries.pop,
            limit=limit,
        )


class MemoryAccessTokenRevocationStore:
    """Thread-safe in-memory access-token JTI revocation store with bounded UTC TTL pruning."""

    __slots__ = ("_clock", "_max_entries", "_shard_mask", "_shards")

    def __init__(
        self,
        *,
        clock: Callable[[], datetime] | None = None,
        max_entries: int | None = None,
    ) -> None:
        """Initialize an empty in-memory revocation store.

        Args:
            clock: Callable returning timezone-aware UTC ``datetime``; defaults to ``datetime.now(UTC)``.
            max_entries: Optional upper bound on retained live revocations.

        Raises:
            ImproperConfigurationError: When ``max_entries`` is non-positive.
        """
        if max_entries is not None and (type(max_entries) is not int or max_entries < 1):
            msg = "MemoryAccessTokenRevocationStore.max_entries must be a positive integer"
            raise ImproperConfigurationError(msg)
        self._clock: Callable[[], datetime] = clock or utc_now
        self._max_entries = max_entries
        shard_count = 1 if max_entries is not None else _REVOCATION_SHARD_COUNT
        self._shard_mask = shard_count - 1
        self._shards: tuple[_RevocationShard, ...] = tuple(_RevocationShard() for _ in range(shard_count))

    async def revoke(
        self,
        jti: str,
        *,
        subject: str,
        expires_at: datetime | None = None,
    ) -> None:
        """Record ``jti`` as revoked for ``subject`` until ``expires_at`` (or indefinitely when None).

        Args:
            jti: Unique access-token identifier (``jti`` claim).
            subject: Subject identifier (``sub`` claim) bound to the token.
            expires_at: Optional timezone-aware expiration timestamp matching the token's ``exp``.

        Raises:
            ValueError: When ``jti`` or ``subject`` is blank or ``expires_at`` is naive.
            RuntimeError: When ``max_entries`` is configured and full after pruning expired entries.
        """
        if not is_strict_text(jti) or not is_strict_text(subject):
            msg = "Both jti and subject must be non-empty strings without control characters"
            raise ValueError(msg)
        expiry_utc = aware_utc(expires_at) if expires_at is not None else None
        now = aware_utc(self._clock())
        if expiry_utc is not None and expiry_utc <= now:
            return
        key = (subject, jti)
        shard = self._shards[hash(key) & self._shard_mask] if self._shard_mask else self._shards[0]
        with shard.lock:
            shard.prune_locked(now, limit=AMORTIZED_PRUNE_LIMIT)
            if key not in shard.entries and self._max_entries is not None and len(shard.entries) >= self._max_entries:
                shard.prune_locked(now)
                if len(shard.entries) >= self._max_entries:
                    msg = "MemoryAccessTokenRevocationStore capacity reached"
                    raise RuntimeError(msg)
            shard.entries[key] = expiry_utc
            if expiry_utc is not None:
                shard.expiry_heap.push(expiry_utc, key)
                shard.expiry_heap.compact_if_needed(
                    len(shard.entries),
                    lambda: ((exp, k) for k, exp in shard.entries.items() if exp is not None),
                )

    async def is_access_token_revoked(self, jti: str, *, subject: str) -> bool:
        """Return True when ``(subject, jti)`` has an active unexpired revocation record."""
        if not is_strict_text(jti) or not is_strict_text(subject):
            return False
        now = aware_utc(self._clock())
        key = (subject, jti)
        shard = self._shards[hash(key) & self._shard_mask] if self._shard_mask else self._shards[0]
        with shard.lock:
            if key not in shard.entries:
                return False
            expiry = shard.entries[key]
            if expiry is not None and expiry <= now:
                del shard.entries[key]
                return False
            return True

    async def purge_expired(self) -> int:
        """Remove expired revocation records and return the number of pruned entries."""
        now = aware_utc(self._clock())
        removed = 0
        for shard in self._shards:
            with shard.lock:
                removed += shard.prune_locked(now)
        return removed

    def __len__(self) -> int:
        """Return the number of currently stored revocation entries."""
        total = 0
        for shard in self._shards:
            with shard.lock:
                total += len(shard.entries)
        return total


class KVAccessTokenRevocationStore:
    """Fail-closed access-token revocation store backed by any ``KeyValueStoreProtocol``."""

    __slots__ = ("_clock", "_default_ttl", "_key_prefix", "_store")

    def __init__(
        self,
        store: "KeyValueStoreProtocol",
        *,
        key_prefix: str = "vertebra:revoked_jti",
        default_ttl: timedelta | None = timedelta(hours=1),
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        """Wrap ``store`` as a fail-closed ``AccessTokenRevocationStore``.

        Args:
            store: Underlying async key-value store.
            key_prefix: Keyspace prefix for hashed ``(subject, jti)`` revocation keys.
            default_ttl: Fallback TTL applied when ``revoke`` omits ``expires_at``.
            clock: Callable returning timezone-aware UTC ``datetime``.

        Raises:
            ImproperConfigurationError: When ``store``, ``key_prefix``, ``default_ttl``, or ``clock`` is invalid.
        """
        if not is_strict_text(key_prefix):
            msg = "KVAccessTokenRevocationStore.key_prefix must be non-empty without control characters"
            raise ImproperConfigurationError(msg)
        if default_ttl is not None and default_ttl <= timedelta(0):
            msg = "KVAccessTokenRevocationStore.default_ttl must be positive when set"
            raise ImproperConfigurationError(msg)
        self._store = store
        self._key_prefix = key_prefix.strip(":")
        self._default_ttl = default_ttl
        self._clock: Callable[[], datetime] = clock or utc_now

    @property
    def store(self) -> "KeyValueStoreProtocol":
        """Underlying key-value store backing revocation lookups."""
        return self._store

    async def revoke(
        self,
        jti: str,
        *,
        subject: str,
        expires_at: datetime | None = None,
    ) -> None:
        """Persist a revocation marker for ``(subject, jti)`` in the backing store.

        Args:
            jti: Unique access-token identifier.
            subject: Subject identifier bound to the token.
            expires_at: Optional token expiration timestamp used to bound stored TTL.
        """
        if not is_strict_text(jti) or not is_strict_text(subject):
            msg = "Both jti and subject must be non-empty strings without control characters"
            raise ValueError(msg)
        expires_in: timedelta | None
        if expires_at is not None:
            remaining = aware_utc(expires_at) - aware_utc(self._clock())
            if remaining <= timedelta(0):
                return
            expires_in = remaining
        else:
            expires_in = self._default_ttl
        await self._store.set(self._storage_key(subject, jti), b"1", expires_in=expires_in)

    async def is_access_token_revoked(self, jti: str, *, subject: str) -> bool | RevocationUnavailable:
        """Check whether ``(subject, jti)`` is revoked, failing closed with ``RevocationUnavailable`` on error."""
        if not is_strict_text(jti) or not is_strict_text(subject):
            return False
        try:
            return bool(await self._store.exists(self._storage_key(subject, jti)))
        except Exception:
            _logger.exception("Access token revocation lookup failed for key prefix %r", self._key_prefix)
            return RevocationUnavailable()

    def _storage_key(self, subject: str, jti: str) -> str:
        """Compute a collision-free hashed storage key for ``(subject, jti)``."""
        digest = hashlib.sha256(f"{subject}\x00{jti}".encode()).hexdigest()
        return f"{self._key_prefix}:{digest}"


class SQLSpecAccessTokenRevocationStore(KVAccessTokenRevocationStore):
    """Fail-closed access-token revocation store backed by a SQLSpec database table."""

    __slots__ = ()
    _store: "TableBackedStoreProtocol"

    def __init__(
        self,
        config: Any,
        *,
        table_name: str = "vertebra_revoked_tokens",
        key_prefix: str = "vertebra:revoked_jti",
        default_ttl: timedelta | None = timedelta(hours=1),
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        """Initialize a SQLSpec-backed revocation store.

        Args:
            config: Sync or async SQLSpec configuration object.
            table_name: Database table storing revocation entries.
            key_prefix: Keyspace prefix for hashed ``(subject, jti)`` keys.
            default_ttl: Fallback TTL applied when ``revoke`` omits ``expires_at``.
            clock: Callable returning timezone-aware UTC ``datetime``.
        """
        backing_store: TableBackedStoreProtocol = resolve_sqlspec_store(config, table_name=table_name)
        super().__init__(
            backing_store,
            key_prefix=key_prefix,
            default_ttl=default_ttl,
            clock=clock,
        )

    async def create_table(self) -> None:
        """Create the backing SQLSpec revocation table and expiry index if absent."""
        await self._store.create_table()

    async def purge_expired(self) -> int:
        """Delete expired rows from the backing SQLSpec table and return the removed count."""
        return await self._store.delete_expired()


class MemorySecurityEpochStore:
    """Thread-safe in-memory ``SecurityEpochStore`` tracking monotonic epochs per subject."""

    __slots__ = ("_epochs", "_lock")

    def __init__(self, initial_epochs: Mapping[str, int] | None = None) -> None:
        """Initialize an in-memory epoch store with optional starting epochs.

        Args:
            initial_epochs: Optional mapping of ``subject`` to non-negative integer epoch.

        Raises:
            ImproperConfigurationError: When any initial subject is blank or epoch is out of range.
        """
        epochs: dict[str, int] = {}
        if initial_epochs is not None:
            for subject, epoch in initial_epochs.items():
                if not is_strict_text(subject):
                    msg = "SecurityEpochStore subject must be a non-empty string without control characters"
                    raise ImproperConfigurationError(msg)
                if not valid_security_epoch(epoch):
                    msg = f"SecurityEpochStore epoch must be an integer between 0 and {MAX_SECURITY_EPOCH}"
                    raise ImproperConfigurationError(msg)
                epochs[subject] = epoch
        self._epochs = epochs
        self._lock = threading.Lock()

    async def current_epoch(self, subject: str) -> int:
        """Return the current security epoch for ``subject``, defaulting to 0."""
        with self._lock:
            return self._epochs.get(subject, 0)

    async def bump_epoch(self, subject: str) -> int:
        """Increment and return the security epoch for ``subject``.

        Raises:
            ValueError: When ``subject`` is blank or the epoch has reached the 64-bit signed maximum.
        """
        if not is_strict_text(subject):
            msg = "SecurityEpochStore subject must be a non-empty string without control characters"
            raise ValueError(msg)
        with self._lock:
            current = self._epochs.get(subject, 0)
            if current >= MAX_SECURITY_EPOCH:
                msg = f"Security epoch exhausted for subject {subject!r}"
                raise ValueError(msg)
            next_epoch = current + 1
            self._epochs[subject] = next_epoch
            return next_epoch


_logger = logging.getLogger(__name__)
