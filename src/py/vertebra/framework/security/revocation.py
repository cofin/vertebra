"""Access-token JTI revocation stores and per-subject security epoch stores."""

import hashlib
import logging
import threading
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

import msgspec

from vertebra.framework.exceptions import ServiceUnavailableException
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import import_string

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


class MemoryAccessTokenRevocationStore:
    """Thread-safe in-memory access-token JTI revocation store with UTC TTL pruning."""

    __slots__ = ("_clock", "_entries", "_lock", "_max_entries")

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
            ImproperConfigurationError: When ``max_entries`` is non-positive or ``clock`` is not callable.
        """
        if max_entries is not None and (type(max_entries) is not int or max_entries < 1):
            msg = "MemoryAccessTokenRevocationStore.max_entries must be a positive integer"
            raise ImproperConfigurationError(msg)
        self._clock: Callable[[], datetime] = clock or _utc_now
        self._max_entries = max_entries
        self._entries: dict[tuple[str, str], datetime | None] = {}
        self._lock = threading.Lock()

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
        if not _is_strict_text(jti) or not _is_strict_text(subject):
            msg = "Both jti and subject must be non-empty strings without control characters"
            raise ValueError(msg)
        expiry_utc = _aware_utc(expires_at) if expires_at is not None else None
        now = _aware_utc(self._clock())
        if expiry_utc is not None and expiry_utc <= now:
            return
        key = (subject, jti)
        with self._lock:
            self._prune_locked(now)
            if key not in self._entries and self._max_entries is not None and len(self._entries) >= self._max_entries:
                msg = "MemoryAccessTokenRevocationStore capacity reached"
                raise RuntimeError(msg)
            self._entries[key] = expiry_utc

    async def is_access_token_revoked(self, jti: str, *, subject: str) -> bool:
        """Return True when ``(subject, jti)`` has an active unexpired revocation record."""
        if not _is_strict_text(jti) or not _is_strict_text(subject):
            return False
        now = _aware_utc(self._clock())
        key = (subject, jti)
        with self._lock:
            if key not in self._entries:
                return False
            expiry = self._entries[key]
            if expiry is not None and expiry <= now:
                del self._entries[key]
                return False
            return True

    async def purge_expired(self) -> int:
        """Remove expired revocation records and return the number of pruned entries."""
        now = _aware_utc(self._clock())
        with self._lock:
            return self._prune_locked(now)

    def __len__(self) -> int:
        """Return the number of currently stored revocation entries."""
        with self._lock:
            return len(self._entries)

    def _prune_locked(self, now: datetime) -> int:
        """Delete entries whose ``expires_at`` is at or before ``now`` while holding ``self._lock``."""
        expired = [key for key, expiry in self._entries.items() if expiry is not None and expiry <= now]
        for key in expired:
            del self._entries[key]
        return len(expired)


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
        if not _is_strict_text(key_prefix):
            msg = "KVAccessTokenRevocationStore.key_prefix must be non-empty without control characters"
            raise ImproperConfigurationError(msg)
        if default_ttl is not None and default_ttl <= timedelta(0):
            msg = "KVAccessTokenRevocationStore.default_ttl must be positive when set"
            raise ImproperConfigurationError(msg)
        self._store = store
        self._key_prefix = key_prefix.strip(":")
        self._default_ttl = default_ttl
        self._clock: Callable[[], datetime] = clock or _utc_now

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
        if not _is_strict_text(jti) or not _is_strict_text(subject):
            msg = "Both jti and subject must be non-empty strings without control characters"
            raise ValueError(msg)
        expires_in: timedelta | None
        if expires_at is not None:
            remaining = _aware_utc(expires_at) - _aware_utc(self._clock())
            if remaining <= timedelta(0):
                return
            expires_in = remaining
        else:
            expires_in = self._default_ttl
        await self._store.set(self._storage_key(subject, jti), b"1", expires_in=expires_in)

    async def is_access_token_revoked(self, jti: str, *, subject: str) -> bool | RevocationUnavailable:
        """Check whether ``(subject, jti)`` is revoked, failing closed with ``RevocationUnavailable`` on error."""
        if not _is_strict_text(jti) or not _is_strict_text(subject):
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
        resolve_factory = import_string("vertebra.framework.stores.resolve_store_factory")
        try:
            store_factory: Any = resolve_factory("sqlspec")
        except LookupError:
            store_factory = import_string("vertebra.extensions.sqlspec.store.SQLSpecStore")
        backing_store: TableBackedStoreProtocol = store_factory(config, table_name=table_name)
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
                if not _is_strict_text(subject):
                    msg = "SecurityEpochStore subject must be a non-empty string without control characters"
                    raise ImproperConfigurationError(msg)
                if type(epoch) is not int or not 0 <= epoch <= _MAX_SECURITY_EPOCH:
                    msg = f"SecurityEpochStore epoch must be an integer between 0 and {_MAX_SECURITY_EPOCH}"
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
        if not _is_strict_text(subject):
            msg = "SecurityEpochStore subject must be a non-empty string without control characters"
            raise ValueError(msg)
        with self._lock:
            current = self._epochs.get(subject, 0)
            if current >= _MAX_SECURITY_EPOCH:
                msg = f"Security epoch exhausted for subject {subject!r}"
                raise ValueError(msg)
            next_epoch = current + 1
            self._epochs[subject] = next_epoch
            return next_epoch


_MAX_SECURITY_EPOCH = 9_223_372_036_854_775_807
_logger = logging.getLogger(__name__)


def _is_strict_text(value: str) -> bool:
    """Return True when ``value`` is non-empty trimmed text without ASCII control characters."""
    return bool(value) and value == value.strip() and all(ord(ch) >= 32 and ord(ch) != 127 for ch in value)


def _utc_now() -> datetime:
    """Return the current timezone-aware UTC timestamp."""
    return datetime.now(UTC)


def _aware_utc(value: datetime) -> datetime:
    """Validate that ``value`` is timezone-aware and convert it to UTC."""
    if value.tzinfo is None or value.utcoffset() is None:
        msg = "Timestamp must be timezone-aware"
        raise ValueError(msg)
    return value.astimezone(UTC)
