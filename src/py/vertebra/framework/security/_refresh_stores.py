"""SHA-256 refresh-token models, store protocol, and Memory, KV, and SQLSpec backends."""

from __future__ import annotations

import hashlib
import math
import threading
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Final, Protocol, runtime_checkable

import anyio
import msgspec

from vertebra.framework.stores import (
    AtomicKeyValueStoreProtocol,
    ExpirableStoreProtocol,
    KeyValueStoreProtocol,
    NamespacedStore,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import import_string
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.store import SQLSpecStore

__all__ = (
    "KVRefreshTokenStore",
    "MemoryRefreshTokenStore",
    "RefreshRotationOutcome",
    "RefreshRotationResult",
    "RefreshTokenConfig",
    "RefreshTokenRecord",
    "RefreshTokenStore",
    "SQLSpecRefreshTokenStore",
    "hash_refresh_token",
)

_MIN_REFRESH_LIFETIME: Final[timedelta] = timedelta(seconds=60)
_MAX_REFRESH_LIFETIME: Final[timedelta] = timedelta(days=365)
_DEFAULT_REVOCATION_TTL: Final[timedelta] = timedelta(days=30)
_MIN_TOKEN_BYTES: Final[int] = 32
_MAX_TOKEN_BYTES: Final[int] = 64
_MAX_SECURITY_EPOCH: Final[int] = 9_223_372_036_854_775_807
_SHA256_HEX_LENGTH: Final[int] = 64
_LOWER_HEX_DIGITS: Final[frozenset[str]] = frozenset("0123456789abcdef")


def hash_refresh_token(raw_token: str) -> str:
    """Compute the 64-character lowercase SHA-256 hex digest of a raw refresh token.

    Args:
        raw_token: Non-empty ASCII opaque refresh token string.

    Returns:
        64-character lowercase hexadecimal SHA-256 digest.

    Raises:
        ValueError: When ``raw_token`` is blank, non-ASCII, or contains ASCII control characters.
    """
    if not raw_token or not raw_token.strip() or not raw_token.isascii():
        msg = "Refresh token must be a non-empty ASCII string"
        raise ValueError(msg)
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in raw_token):
        msg = "Refresh token must not contain ASCII control characters"
        raise ValueError(msg)
    return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()


class RefreshRotationOutcome(StrEnum):
    """Classification of a refresh-token rotation attempt."""

    ROTATED = "rotated"
    INVALID = "invalid"
    EXPIRED = "expired"
    REPLAY_DETECTED = "replay_detected"
    REVOKED = "revoked"
    EPOCH_MISMATCH = "epoch_mismatch"
    RATE_LIMITED = "rate_limited"
    UNAVAILABLE = "unavailable"


class RefreshTokenConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Configuration governing refresh-token lifetime, entropy, prefix, and replay handling."""

    lifetime: timedelta = timedelta(days=30)
    token_bytes: int = 32
    bump_epoch_on_replay: bool = True
    token_prefix: str = "vtb_rt_"

    def __post_init__(self) -> None:
        """Validate lifetime bounds, entropy size, replay policy flag, and printable ASCII prefix."""
        if (
            self.lifetime.microseconds != 0
            or self.lifetime < _MIN_REFRESH_LIFETIME
            or self.lifetime > _MAX_REFRESH_LIFETIME
        ):
            msg = "RefreshTokenConfig.lifetime must be a whole-second timedelta between 60 seconds and 365 days"
            raise ImproperConfigurationError(msg)

        raw_token_bytes: object = self.token_bytes
        if type(raw_token_bytes) is not int or not (_MIN_TOKEN_BYTES <= self.token_bytes <= _MAX_TOKEN_BYTES):
            msg = f"RefreshTokenConfig.token_bytes must be an integer between {_MIN_TOKEN_BYTES} and {_MAX_TOKEN_BYTES}"
            raise ImproperConfigurationError(msg)

        raw_bump: object = self.bump_epoch_on_replay
        if type(raw_bump) is not bool:
            msg = "RefreshTokenConfig.bump_epoch_on_replay must be a boolean"
            raise ImproperConfigurationError(msg)

        if not self.token_prefix or not all(33 <= ord(ch) <= 126 for ch in self.token_prefix):
            msg = "RefreshTokenConfig.token_prefix must be non-empty printable ASCII without whitespace"
            raise ImproperConfigurationError(msg)


class RefreshTokenRecord(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Persisted refresh-token metadata storing only the SHA-256 hex digest of the token."""

    token_id: str
    token_hash: str
    family_id: str
    subject: str
    issued_at: datetime
    expires_at: datetime
    tenant_id: str | None = None
    security_epoch: int = 0
    scopes: tuple[str, ...] = ()
    roles: tuple[str, ...] = ()
    email: str | None = None
    auth_time: datetime | None = None
    amr: tuple[str, ...] = ()
    security_traits: tuple[str, ...] = ()
    rotated_at: datetime | None = None
    revoked_at: datetime | None = None
    replaced_by_id: str | None = None

    def __post_init__(self) -> None:
        """Validate identifiers, digest format, security epoch, metadata tuples, and UTC timestamps."""
        if not _is_strict_text(self.token_id):
            msg = "RefreshTokenRecord.token_id must be non-empty strict text"
            raise ValueError(msg)
        if not _is_sha256_hex(self.token_hash):
            msg = "RefreshTokenRecord.token_hash must be a 64-character lowercase SHA-256 hex digest"
            raise ValueError(msg)
        if not _is_strict_text(self.family_id):
            msg = "RefreshTokenRecord.family_id must be non-empty strict text"
            raise ValueError(msg)
        if not _is_strict_text(self.subject):
            msg = "RefreshTokenRecord.subject must be non-empty strict text"
            raise ValueError(msg)
        if self.tenant_id is not None and not _is_strict_text(self.tenant_id):
            msg = "RefreshTokenRecord.tenant_id must be non-empty strict text when set"
            raise ValueError(msg)
        if self.email is not None and not _is_strict_text(self.email):
            msg = "RefreshTokenRecord.email must be non-empty strict text when set"
            raise ValueError(msg)
        if self.replaced_by_id is not None and not _is_strict_text(self.replaced_by_id):
            msg = "RefreshTokenRecord.replaced_by_id must be non-empty strict text when set"
            raise ValueError(msg)

        raw_epoch: object = self.security_epoch
        if type(raw_epoch) is not int or not (0 <= self.security_epoch <= _MAX_SECURITY_EPOCH):
            msg = f"RefreshTokenRecord.security_epoch must be an integer between 0 and {_MAX_SECURITY_EPOCH}"
            raise ValueError(msg)

        issued_utc = _aware_utc(self.issued_at)
        expires_utc = _aware_utc(self.expires_at)
        if expires_utc <= issued_utc:
            msg = "RefreshTokenRecord.expires_at must be strictly after issued_at"
            raise ValueError(msg)
        auth_time_utc = _aware_utc(self.auth_time) if self.auth_time is not None else None
        rotated_utc = _aware_utc(self.rotated_at) if self.rotated_at is not None else None
        revoked_utc = _aware_utc(self.revoked_at) if self.revoked_at is not None else None

        msgspec.structs.force_setattr(self, "issued_at", issued_utc)
        msgspec.structs.force_setattr(self, "expires_at", expires_utc)
        msgspec.structs.force_setattr(self, "auth_time", auth_time_utc)
        msgspec.structs.force_setattr(self, "rotated_at", rotated_utc)
        msgspec.structs.force_setattr(self, "revoked_at", revoked_utc)

        raw_scopes: Any = self.scopes
        if not isinstance(raw_scopes, tuple):
            raw_scopes = tuple(raw_scopes)
            msgspec.structs.force_setattr(self, "scopes", raw_scopes)
        if any(not isinstance(item, str) or not _is_strict_text(item) for item in raw_scopes):
            msg = "RefreshTokenRecord.scopes must contain non-empty strict text entries"
            raise ValueError(msg)

        raw_roles: Any = self.roles
        if not isinstance(raw_roles, tuple):
            raw_roles = tuple(raw_roles)
            msgspec.structs.force_setattr(self, "roles", raw_roles)
        if any(not isinstance(item, str) or not _is_strict_text(item) for item in raw_roles):
            msg = "RefreshTokenRecord.roles must contain non-empty strict text entries"
            raise ValueError(msg)

        raw_amr: Any = self.amr
        if not isinstance(raw_amr, tuple):
            raw_amr = tuple(raw_amr)
            msgspec.structs.force_setattr(self, "amr", raw_amr)
        if any(not isinstance(item, str) or not _is_strict_text(item) for item in raw_amr):
            msg = "RefreshTokenRecord.amr must contain non-empty strict text entries"
            raise ValueError(msg)

        raw_traits: Any = self.security_traits
        if not isinstance(raw_traits, tuple):
            raw_traits = tuple(raw_traits)
            msgspec.structs.force_setattr(self, "security_traits", raw_traits)
        if any(not isinstance(item, str) or not _is_strict_text(item) for item in raw_traits):
            msg = "RefreshTokenRecord.security_traits must contain non-empty strict text entries"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Return a redacted representation omitting the token digest."""
        return (
            f"RefreshTokenRecord(token_id={self.token_id!r}, token_hash=<redacted>, "
            f"family_id={self.family_id!r}, subject={self.subject!r}, "
            f"tenant_id={self.tenant_id!r}, security_epoch={self.security_epoch!r}, "
            f"issued_at={self.issued_at!r}, expires_at={self.expires_at!r}, "
            f"rotated_at={self.rotated_at!r}, revoked_at={self.revoked_at!r}, "
            f"replaced_by_id={self.replaced_by_id!r})"
        )


class RefreshRotationResult(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Structured result returned by refresh-token rotation attempts."""

    outcome: RefreshRotationOutcome
    raw_token: str | None = None
    record: RefreshTokenRecord | None = None
    prior_record: RefreshTokenRecord | None = None
    family_revoked: bool = False
    epoch_bumped: bool = False
    retry_after: int | None = None

    def __repr__(self) -> str:
        """Return a redacted representation omitting any raw refresh token."""
        raw_display = "<redacted>" if self.raw_token is not None else "None"
        return (
            f"RefreshRotationResult(outcome={self.outcome!r}, raw_token={raw_display}, "
            f"record={self.record!r}, prior_record={self.prior_record!r}, "
            f"family_revoked={self.family_revoked!r}, epoch_bumped={self.epoch_bumped!r}, "
            f"retry_after={self.retry_after!r})"
        )


@runtime_checkable
class RefreshTokenStore(Protocol):
    """Protocol for refresh-token storage, atomic single-use rotation, and family revocation."""

    async def create(self, record: RefreshTokenRecord) -> None:
        """Persist a newly created refresh-token record."""
        ...

    async def get_by_hash(self, token_hash: str) -> RefreshTokenRecord | None:
        """Return the stored refresh-token record matching ``token_hash``, or None when absent."""
        ...

    async def rotate(
        self,
        token_hash: str,
        replacement: RefreshTokenRecord,
        *,
        now: datetime,
    ) -> RefreshRotationResult:
        """Atomically rotate ``token_hash`` into ``replacement`` or report replay, revocation, or expiry."""
        ...

    async def revoke_family(self, family_id: str, *, now: datetime) -> int:
        """Revoke all tokens in ``family_id`` and mark the family revoked, returning newly revoked token count."""
        ...

    async def revoke_subject(self, subject: str, *, now: datetime) -> int:
        """Revoke all token families belonging to ``subject``, returning newly revoked token count."""
        ...

    async def is_family_revoked(self, family_id: str) -> bool:
        """Return True when ``family_id`` is currently revoked."""
        ...

    async def purge_expired(self, *, now: datetime | None = None) -> int:
        """Remove expired token entries and return the number of removed records."""
        ...


class MemoryRefreshTokenStore:
    """Thread-safe in-memory ``RefreshTokenStore`` with atomic rotation and family revocation."""

    __slots__ = ("_by_family", "_by_hash", "_by_subject", "_clock", "_lock", "_revoked_families")

    def __init__(self, *, clock: Callable[[], datetime] | None = None) -> None:
        """Initialize an empty in-memory refresh-token store.

        Args:
            clock: Callable returning timezone-aware UTC ``datetime``; defaults to ``datetime.now(UTC)``.
        """
        self._clock: Callable[[], datetime] = clock or _utc_now
        self._lock = threading.Lock()
        self._by_hash: dict[str, RefreshTokenRecord] = {}
        self._by_family: dict[str, set[str]] = {}
        self._by_subject: dict[str, set[str]] = {}
        self._revoked_families: dict[str, datetime] = {}

    async def create(self, record: RefreshTokenRecord) -> None:
        """Persist ``record`` after verifying digest uniqueness and active family state.

        Raises:
            ValueError: When ``record.token_hash`` already exists or ``record.family_id`` is revoked.
        """
        with self._lock:
            if record.token_hash in self._by_hash:
                msg = "Refresh token hash already exists in store"
                raise ValueError(msg)
            if record.family_id in self._revoked_families:
                msg = "Cannot create refresh token in a revoked family"
                raise ValueError(msg)
            self._by_hash[record.token_hash] = record
            self._by_family.setdefault(record.family_id, set()).add(record.token_hash)
            self._by_subject.setdefault(record.subject, set()).add(record.family_id)

    async def get_by_hash(self, token_hash: str) -> RefreshTokenRecord | None:
        """Return the stored record for ``token_hash``, or None if absent or malformed."""
        if not _is_sha256_hex(token_hash):
            return None
        with self._lock:
            return self._by_hash.get(token_hash)

    async def rotate(
        self,
        token_hash: str,
        replacement: RefreshTokenRecord,
        *,
        now: datetime,
    ) -> RefreshRotationResult:
        """Atomically rotate ``token_hash`` to ``replacement`` under ``self._lock``."""
        now_utc = _aware_utc(now)
        with self._lock:
            if not _is_sha256_hex(token_hash):
                return RefreshRotationResult(outcome=RefreshRotationOutcome.INVALID)
            record = self._by_hash.get(token_hash)
            if record is None:
                return RefreshRotationResult(outcome=RefreshRotationOutcome.INVALID)

            if record.revoked_at is not None or record.family_id in self._revoked_families:
                self._ensure_family_revoked_locked(record.family_id, record.expires_at)
                if record.revoked_at is None:
                    self._by_hash[token_hash] = msgspec.structs.replace(record, revoked_at=now_utc)
                return RefreshRotationResult(
                    outcome=RefreshRotationOutcome.REVOKED,
                    prior_record=record,
                    family_revoked=True,
                )

            if record.rotated_at is not None or record.replaced_by_id is not None:
                self._revoke_family_locked(record.family_id, now_utc, min_expires_at=record.expires_at)
                return RefreshRotationResult(
                    outcome=RefreshRotationOutcome.REPLAY_DETECTED,
                    prior_record=record,
                    family_revoked=True,
                )

            if record.expires_at <= now_utc:
                return RefreshRotationResult(
                    outcome=RefreshRotationOutcome.EXPIRED,
                    prior_record=record,
                )

            _validate_replacement(record, replacement, token_hash)
            if replacement.token_hash in self._by_hash:
                msg = "Replacement refresh token hash already exists in store"
                raise ValueError(msg)

            updated_prior = msgspec.structs.replace(
                record,
                rotated_at=now_utc,
                replaced_by_id=replacement.token_id,
            )
            self._by_hash[token_hash] = updated_prior
            self._by_hash[replacement.token_hash] = replacement
            self._by_family.setdefault(replacement.family_id, set()).add(replacement.token_hash)
            self._by_subject.setdefault(replacement.subject, set()).add(replacement.family_id)
            return RefreshRotationResult(
                outcome=RefreshRotationOutcome.ROTATED,
                record=replacement,
                prior_record=updated_prior,
            )

    async def revoke_family(self, family_id: str, *, now: datetime) -> int:
        """Revoke all tokens in ``family_id`` and record the family revocation expiry."""
        if not _is_strict_text(family_id):
            msg = "family_id must be non-empty strict text"
            raise ValueError(msg)
        now_utc = _aware_utc(now)
        with self._lock:
            return self._revoke_family_locked(family_id, now_utc)

    async def revoke_subject(self, subject: str, *, now: datetime) -> int:
        """Revoke every refresh-token family owned by ``subject``."""
        if not _is_strict_text(subject):
            msg = "subject must be non-empty strict text"
            raise ValueError(msg)
        now_utc = _aware_utc(now)
        with self._lock:
            family_ids = tuple(self._by_subject.get(subject, ()))
            revoked = 0
            for family_id in family_ids:
                revoked += self._revoke_family_locked(family_id, now_utc)
            return revoked

    async def is_family_revoked(self, family_id: str) -> bool:
        """Return True when ``family_id`` has an active revocation entry."""
        if not _is_strict_text(family_id):
            return False
        with self._lock:
            return family_id in self._revoked_families

    async def purge_expired(self, *, now: datetime | None = None) -> int:
        """Remove expired token records and expired family revocation markers under ``self._lock``."""
        now_utc = _aware_utc(self._clock() if now is None else now)
        with self._lock:
            expired_hashes = [token_hash for token_hash, rec in self._by_hash.items() if rec.expires_at <= now_utc]
            for token_hash in expired_hashes:
                rec = self._by_hash.pop(token_hash)
                family_hashes = self._by_family.get(rec.family_id)
                if family_hashes is not None:
                    family_hashes.discard(token_hash)
                    if not family_hashes:
                        self._by_family.pop(rec.family_id, None)
                        subject_families = self._by_subject.get(rec.subject)
                        if subject_families is not None:
                            subject_families.discard(rec.family_id)
                            if not subject_families:
                                self._by_subject.pop(rec.subject, None)

            expired_families = [
                family_id for family_id, revoked_until in self._revoked_families.items() if revoked_until <= now_utc
            ]
            for family_id in expired_families:
                self._revoked_families.pop(family_id, None)

            return len(expired_hashes)

    def _revoke_family_locked(
        self,
        family_id: str,
        now_utc: datetime,
        *,
        min_expires_at: datetime | None = None,
    ) -> int:
        """Mark all unrevoked records in ``family_id`` revoked and update ``_revoked_families``."""
        family_hashes = tuple(self._by_family.get(family_id, ()))
        revoked = 0
        max_expires_at = min_expires_at
        for token_hash in family_hashes:
            rec = self._by_hash.get(token_hash)
            if rec is None:
                continue
            max_expires_at = rec.expires_at if max_expires_at is None else max(max_expires_at, rec.expires_at)
            if rec.revoked_at is None:
                self._by_hash[token_hash] = msgspec.structs.replace(rec, revoked_at=now_utc)
                revoked += 1
        marker_expires_at = max_expires_at if max_expires_at is not None else now_utc + _DEFAULT_REVOCATION_TTL
        existing = self._revoked_families.get(family_id)
        self._revoked_families[family_id] = marker_expires_at if existing is None else max(existing, marker_expires_at)
        return revoked

    def _ensure_family_revoked_locked(self, family_id: str, fallback_expires_at: datetime) -> None:
        """Ensure ``_revoked_families[family_id]`` is populated with the family's maximum ``expires_at``."""
        max_expires_at = fallback_expires_at
        for token_hash in self._by_family.get(family_id, ()):
            rec = self._by_hash.get(token_hash)
            if rec is not None and rec.expires_at > max_expires_at:
                max_expires_at = rec.expires_at
        existing = self._revoked_families.get(family_id)
        self._revoked_families[family_id] = max_expires_at if existing is None else max(existing, max_expires_at)


class KVRefreshTokenStore:
    """``RefreshTokenStore`` persisted over any ``KeyValueStoreProtocol`` backend.

    When the backing store implements ``AtomicKeyValueStoreProtocol`` (including
    ``MemoryStore``, ``RedisStore``, ``ValkeyStore``, ``SQLSpecStore``, and
    ``NamespacedStore`` wrapping an atomic store), cross-process single-use rotation
    atomicity is enforced via ``set_if_absent`` on ``{key_prefix}:used:{token_hash}``
    before persisting the replacement record. Backing stores that do not implement
    ``AtomicKeyValueStoreProtocol`` fall back to the in-process ``anyio.Lock``.
    """

    __slots__ = ("_clock", "_default_ttl", "_key_prefix", "_lock", "_store")

    def __init__(
        self,
        store: KeyValueStoreProtocol,
        *,
        key_prefix: str = "vertebra:refresh_token",
        default_ttl: timedelta = timedelta(days=30),
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        """Wrap ``store`` as a ``RefreshTokenStore`` with hashed family and subject indexes.

        Args:
            store: Underlying asynchronous key-value store.
            key_prefix: Keyspace prefix for token, revocation, family, and subject keys.
            default_ttl: Fallback TTL used when revoking an empty family or storing already-elapsed timestamps.
            clock: Callable returning timezone-aware UTC ``datetime``; defaults to ``datetime.now(UTC)``.

        Raises:
            ImproperConfigurationError: When ``key_prefix`` or ``default_ttl`` is invalid.
        """
        if not _is_strict_text(key_prefix) or not key_prefix.strip(":"):
            msg = "KVRefreshTokenStore.key_prefix must be non-empty without control characters"
            raise ImproperConfigurationError(msg)
        if default_ttl <= timedelta(0):
            msg = "KVRefreshTokenStore.default_ttl must be a positive timedelta"
            raise ImproperConfigurationError(msg)
        self._store = store
        self._key_prefix = key_prefix.strip(":")
        self._default_ttl = default_ttl
        self._clock: Callable[[], datetime] = clock or _utc_now
        self._lock = anyio.Lock()

    @property
    def store(self) -> KeyValueStoreProtocol:
        """Underlying key-value store backing refresh-token persistence."""
        return self._store

    async def create(self, record: RefreshTokenRecord) -> None:
        """Persist ``record`` and update hashed family and subject indexes.

        Raises:
            ValueError: When ``record.token_hash`` already exists or ``record.family_id`` is revoked.
        """
        async with self._lock:
            token_key = self._token_key(record.token_hash)
            if await self._store.exists(token_key):
                msg = "Refresh token hash already exists in store"
                raise ValueError(msg)
            if await self._store.exists(self._family_revoked_key(record.family_id)):
                msg = "Cannot create refresh token in a revoked family"
                raise ValueError(msg)
            await self._store.set(
                token_key,
                encode_json_bytes(record),
                expires_in=self._ttl_for(record.expires_at),
            )
            await self._add_to_family_index(record.family_id, record.token_hash, record.expires_at)
            await self._add_to_subject_index(record.subject, record.family_id, record.expires_at)

    async def get_by_hash(self, token_hash: str) -> RefreshTokenRecord | None:
        """Load and decode ``RefreshTokenRecord`` by ``token_hash``, or return None if absent."""
        if not _is_sha256_hex(token_hash):
            return None
        return await self._load_record(token_hash)

    async def rotate(
        self,
        token_hash: str,
        replacement: RefreshTokenRecord,
        *,
        now: datetime,
    ) -> RefreshRotationResult:
        """Atomically rotate ``token_hash`` into ``replacement`` under ``self._lock``."""
        now_utc = _aware_utc(now)
        async with self._lock:
            if not _is_sha256_hex(token_hash):
                return RefreshRotationResult(outcome=RefreshRotationOutcome.INVALID)
            record = await self._load_record(token_hash)
            if record is None:
                return RefreshRotationResult(outcome=RefreshRotationOutcome.INVALID)

            family_revoked = await self._store.exists(self._family_revoked_key(record.family_id))
            if record.revoked_at is not None or family_revoked:
                if not family_revoked:
                    await self._mark_family_revoked_locked(
                        record.family_id,
                        now_utc,
                        min_expires_at=record.expires_at,
                    )
                if record.revoked_at is None:
                    updated_revoked = msgspec.structs.replace(record, revoked_at=now_utc)
                    await self._store.set(
                        self._token_key(token_hash),
                        encode_json_bytes(updated_revoked),
                        expires_in=self._ttl_for(updated_revoked.expires_at, now=now_utc),
                    )
                return RefreshRotationResult(
                    outcome=RefreshRotationOutcome.REVOKED,
                    prior_record=record,
                    family_revoked=True,
                )

            if record.rotated_at is not None or record.replaced_by_id is not None:
                await self._revoke_family_locked(
                    record.family_id,
                    now_utc,
                    known_records={token_hash: record},
                )
                return RefreshRotationResult(
                    outcome=RefreshRotationOutcome.REPLAY_DETECTED,
                    prior_record=record,
                    family_revoked=True,
                )

            if record.expires_at <= now_utc:
                return RefreshRotationResult(
                    outcome=RefreshRotationOutcome.EXPIRED,
                    prior_record=record,
                )

            _validate_replacement(record, replacement, token_hash)
            replacement_key = self._token_key(replacement.token_hash)
            if await self._store.exists(replacement_key):
                msg = "Replacement refresh token hash already exists in store"
                raise ValueError(msg)

            if isinstance(self._store, AtomicKeyValueStoreProtocol) and _supports_atomic_claim(self._store):
                claimed = await self._store.set_if_absent(
                    self._used_key(token_hash),
                    replacement.token_id.encode("utf-8"),
                    expires_in=self._ttl_for(record.expires_at, now=now_utc),
                )
                if not claimed:
                    await self._revoke_family_locked(
                        record.family_id,
                        now_utc,
                        known_records={token_hash: record},
                    )
                    return RefreshRotationResult(
                        outcome=RefreshRotationOutcome.REPLAY_DETECTED,
                        prior_record=record,
                        family_revoked=True,
                    )

            updated_prior = msgspec.structs.replace(
                record,
                rotated_at=now_utc,
                replaced_by_id=replacement.token_id,
            )
            await self._store.set(
                self._token_key(token_hash),
                encode_json_bytes(updated_prior),
                expires_in=self._ttl_for(updated_prior.expires_at, now=now_utc),
            )
            await self._store.set(
                replacement_key,
                encode_json_bytes(replacement),
                expires_in=self._ttl_for(replacement.expires_at, now=now_utc),
            )
            await self._add_to_family_index(
                replacement.family_id,
                replacement.token_hash,
                replacement.expires_at,
                now=now_utc,
            )
            await self._add_to_subject_index(
                replacement.subject,
                replacement.family_id,
                replacement.expires_at,
                now=now_utc,
            )
            return RefreshRotationResult(
                outcome=RefreshRotationOutcome.ROTATED,
                record=replacement,
                prior_record=updated_prior,
            )

    async def revoke_family(self, family_id: str, *, now: datetime) -> int:
        """Revoke every token in ``family_id`` and persist a family revocation marker."""
        if not _is_strict_text(family_id):
            msg = "family_id must be non-empty strict text"
            raise ValueError(msg)
        now_utc = _aware_utc(now)
        async with self._lock:
            return await self._revoke_family_locked(family_id, now_utc)

    async def revoke_subject(self, subject: str, *, now: datetime) -> int:
        """Revoke all refresh-token families indexed for ``subject``."""
        if not _is_strict_text(subject):
            msg = "subject must be non-empty strict text"
            raise ValueError(msg)
        now_utc = _aware_utc(now)
        async with self._lock:
            subject_families = await self._load_index(self._subject_index_key(subject))
            revoked = 0
            for family_id in subject_families:
                revoked += await self._revoke_family_locked(family_id, now_utc)
            return revoked

    async def is_family_revoked(self, family_id: str) -> bool:
        """Return True when the family revocation marker key exists in the backing store."""
        if not _is_strict_text(family_id):
            return False
        return bool(await self._store.exists(self._family_revoked_key(family_id)))

    async def purge_expired(self, *, now: datetime | None = None) -> int:
        """Delegate expired-entry cleanup to ``delete_expired()`` when supported, else return 0."""
        if now is not None:
            _aware_utc(now)
        if isinstance(self._store, ExpirableStoreProtocol):
            return await self._store.delete_expired()
        return 0

    def _token_key(self, token_hash: str) -> str:
        return f"{self._key_prefix}:t:{token_hash}"

    def _used_key(self, token_hash: str) -> str:
        return f"{self._key_prefix}:used:{token_hash}"

    def _family_revoked_key(self, family_id: str) -> str:
        family_digest = hashlib.sha256(family_id.encode("utf-8")).hexdigest()
        return f"{self._key_prefix}:frev:{family_digest}"

    def _family_index_key(self, family_id: str) -> str:
        family_digest = hashlib.sha256(family_id.encode("utf-8")).hexdigest()
        return f"{self._key_prefix}:fam:{family_digest}"

    def _subject_index_key(self, subject: str) -> str:
        subject_digest = hashlib.sha256(subject.encode("utf-8")).hexdigest()
        return f"{self._key_prefix}:sub:{subject_digest}"

    def _ttl_for(self, expires_at: datetime, *, now: datetime | None = None) -> timedelta:
        current = _aware_utc(self._clock() if now is None else now)
        remaining = expires_at - current
        if remaining > timedelta(0):
            return remaining
        return self._default_ttl

    async def _load_record(self, token_hash: str) -> RefreshTokenRecord | None:
        raw = await self._store.get(self._token_key(token_hash))
        if raw is None:
            return None
        try:
            decoded = decode_json(raw, type=RefreshTokenRecord)
        except (msgspec.DecodeError, ValueError):
            return None
        if not isinstance(decoded, RefreshTokenRecord):
            return None
        return decoded

    async def _load_index(self, key: str) -> dict[str, float]:
        raw = await self._store.get(key)
        if raw is None:
            return {}
        try:
            decoded = decode_json(raw)
        except (msgspec.DecodeError, ValueError):
            return {}
        if not isinstance(decoded, Mapping):
            return {}
        entries: dict[str, float] = {}
        for item_key, exp in decoded.items():
            if (
                isinstance(item_key, str)
                and item_key
                and isinstance(exp, (int, float))
                and not isinstance(exp, bool)
                and math.isfinite(exp)
            ):
                entries[item_key] = float(exp)
        return entries

    async def _save_index(
        self,
        key: str,
        entries: Mapping[str, float],
        *,
        now: datetime | None = None,
    ) -> None:
        if not entries:
            await self._store.delete(key)
            return
        max_expires_at = datetime.fromtimestamp(max(entries.values()), tz=UTC)
        await self._store.set(
            key,
            encode_json_bytes(dict(entries)),
            expires_in=self._ttl_for(max_expires_at, now=now),
        )

    async def _add_to_family_index(
        self,
        family_id: str,
        token_hash: str,
        expires_at: datetime,
        *,
        now: datetime | None = None,
    ) -> None:
        key = self._family_index_key(family_id)
        entries = await self._load_index(key)
        entries[token_hash] = expires_at.timestamp()
        await self._save_index(key, entries, now=now)

    async def _add_to_subject_index(
        self,
        subject: str,
        family_id: str,
        expires_at: datetime,
        *,
        now: datetime | None = None,
    ) -> None:
        key = self._subject_index_key(subject)
        entries = await self._load_index(key)
        exp_ts = expires_at.timestamp()
        existing = entries.get(family_id)
        entries[family_id] = exp_ts if existing is None else max(existing, exp_ts)
        await self._save_index(key, entries, now=now)

    async def _revoke_family_locked(
        self,
        family_id: str,
        now_utc: datetime,
        *,
        known_records: Mapping[str, RefreshTokenRecord] | None = None,
    ) -> int:
        indexed = await self._load_index(self._family_index_key(family_id))
        hashes = set(indexed)
        if known_records:
            hashes.update(known_records)

        revoked = 0
        max_expires_at: datetime | None = None
        for token_hash in hashes:
            rec = known_records.get(token_hash) if known_records is not None else None
            if rec is None:
                rec = await self._load_record(token_hash)
            if rec is None:
                continue
            max_expires_at = rec.expires_at if max_expires_at is None else max(max_expires_at, rec.expires_at)
            if rec.revoked_at is None:
                updated = msgspec.structs.replace(rec, revoked_at=now_utc)
                await self._store.set(
                    self._token_key(token_hash),
                    encode_json_bytes(updated),
                    expires_in=self._ttl_for(updated.expires_at, now=now_utc),
                )
                revoked += 1

        if max_expires_at is None and indexed:
            max_expires_at = datetime.fromtimestamp(max(indexed.values()), tz=UTC)

        frev_ttl = self._ttl_for(max_expires_at, now=now_utc) if max_expires_at is not None else self._default_ttl
        await self._store.set(self._family_revoked_key(family_id), b"1", expires_in=frev_ttl)
        return revoked

    async def _mark_family_revoked_locked(
        self,
        family_id: str,
        now_utc: datetime,
        *,
        min_expires_at: datetime,
    ) -> None:
        indexed = await self._load_index(self._family_index_key(family_id))
        max_expires_at = min_expires_at
        if indexed:
            indexed_max = datetime.fromtimestamp(max(indexed.values()), tz=UTC)
            if indexed_max > max_expires_at:
                max_expires_at = indexed_max
        await self._store.set(
            self._family_revoked_key(family_id),
            b"1",
            expires_in=self._ttl_for(max_expires_at, now=now_utc),
        )


class SQLSpecRefreshTokenStore(KVRefreshTokenStore):
    """``RefreshTokenStore`` backed by a SQLSpec database table via lazy ``SQLSpecStore`` resolution."""

    __slots__ = ()
    _store: SQLSpecStore

    def __init__(
        self,
        config: Any,
        *,
        table_name: str = "vertebra_refresh_tokens",
        key_prefix: str = "vertebra:refresh_token",
        default_ttl: timedelta = timedelta(days=30),
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        """Initialize a SQLSpec-backed refresh-token store for a sync or async SQLSpec config.

        Args:
            config: Sync or async SQLSpec configuration object.
            table_name: Database table storing serialized refresh-token entries.
            key_prefix: Keyspace prefix for hashed refresh-token keys.
            default_ttl: Fallback TTL applied when no positive expiry window is available.
            clock: Callable returning timezone-aware UTC ``datetime``.
        """
        sqlspec_store_cls: Any = import_string("vertebra.extensions.sqlspec.store.SQLSpecStore")
        backing_store: SQLSpecStore = sqlspec_store_cls(config, table_name=table_name)
        super().__init__(
            backing_store,
            key_prefix=key_prefix,
            default_ttl=default_ttl,
            clock=clock,
        )

    async def create_table(self) -> None:
        """Create the backing SQLSpec refresh-token table and expiry index if absent."""
        await self._store.create_table()


def _supports_atomic_claim(store: KeyValueStoreProtocol) -> bool:
    """Return True when ``store`` (unwrapping nested ``NamespacedStore`` views) supports atomic claims."""
    current: Any = store
    while isinstance(current, NamespacedStore):
        current = current.store
    return isinstance(current, AtomicKeyValueStoreProtocol)


def _is_strict_text(value: str) -> bool:
    """Return True when ``value`` is non-empty trimmed text without ASCII control characters."""
    return bool(value) and value == value.strip() and all(ord(ch) >= 32 and ord(ch) != 127 for ch in value)


def _is_sha256_hex(value: str) -> bool:
    """Return True when ``value`` is a 64-character lowercase hexadecimal string."""
    return len(value) == _SHA256_HEX_LENGTH and all(ch in _LOWER_HEX_DIGITS for ch in value)


def _utc_now() -> datetime:
    """Return the current timezone-aware UTC timestamp."""
    return datetime.now(UTC)


def _aware_utc(value: datetime) -> datetime:
    """Validate that ``value`` is a timezone-aware datetime and normalize it to UTC."""
    if value.tzinfo is None or value.utcoffset() is None:
        msg = "Timestamp must be a timezone-aware datetime"
        raise ValueError(msg)
    return value.astimezone(UTC)


def _validate_replacement(
    prior: RefreshTokenRecord,
    replacement: RefreshTokenRecord,
    token_hash: str,
) -> None:
    """Verify ``replacement`` belongs to the same family, subject, and tenant as ``prior``."""
    if (
        replacement.family_id != prior.family_id
        or replacement.subject != prior.subject
        or replacement.tenant_id != prior.tenant_id
    ):
        msg = "Replacement refresh token must match prior family_id, subject, and tenant_id"
        raise ValueError(msg)
    if replacement.token_hash == token_hash:
        msg = "Replacement refresh token must have a distinct token_hash"
        raise ValueError(msg)
    if (
        replacement.rotated_at is not None
        or replacement.revoked_at is not None
        or replacement.replaced_by_id is not None
    ):
        msg = "Replacement refresh token must be active without prior rotation or revocation metadata"
        raise ValueError(msg)
