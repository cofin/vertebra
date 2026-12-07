"""Digest-only transport-, epoch-, and purpose-bound step-up authentication grants."""

from __future__ import annotations

import base64
import hashlib
import hmac
import logging
import os
import secrets
import threading
from collections.abc import Callable
from collections.abc import Set as AbstractSet
from datetime import UTC, datetime, timedelta
from typing import Protocol, runtime_checkable

import msgspec

from vertebra.framework.security._crypto import KeyRing
from vertebra.typing import ImproperConfigurationError

__all__ = (
    "DEFAULT_STEP_UP_TTL",
    "MAX_STEP_UP_TTL",
    "MemoryStepUpStore",
    "StepUpCredential",
    "StepUpGrantState",
    "StepUpService",
    "StepUpStore",
)

DEFAULT_STEP_UP_TTL = timedelta(minutes=5)
MAX_STEP_UP_TTL = timedelta(minutes=15)


class StepUpCredential(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Reveal-once opaque step-up credential returned to the caller upon issuance."""

    token: str
    purpose: str
    expires_at: datetime

    def __post_init__(self) -> None:
        """Validate non-empty token, strict purpose text, and timezone-aware UTC expiry."""
        if not _is_strict_text(self.token):
            msg = "StepUpCredential.token must be non-empty strict text"
            raise ValueError(msg)
        if not _is_strict_text(self.purpose):
            msg = "StepUpCredential.purpose must be non-empty strict text"
            raise ValueError(msg)
        utc_expiry = _aware_utc(self.expires_at)
        if utc_expiry is not self.expires_at:
            msgspec.structs.force_setattr(self, "expires_at", utc_expiry)

    def __repr__(self) -> str:
        """Return a redacted representation hiding the reveal-once token."""
        return f"StepUpCredential(token=<redacted>, purpose={self.purpose!r}, expires_at={self.expires_at!r})"


class StepUpGrantState(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Digest-only one-time step-up grant bound to principal, epoch, purpose, and transport."""

    grant_digest: bytes
    transport_digest: bytes
    principal_id: str
    security_epoch: int
    purpose: str
    authenticated_at: datetime
    expires_at: datetime
    methods: frozenset[str] = msgspec.field(default_factory=frozenset)
    traits: frozenset[str] = msgspec.field(default_factory=frozenset)

    def __post_init__(self) -> None:
        """Validate HMAC-SHA256 digest widths, identity/epoch/purpose bindings, and <= 15m TTL."""
        auth_utc = _aware_utc(self.authenticated_at)
        exp_utc = _aware_utc(self.expires_at)
        if auth_utc is not self.authenticated_at:
            msgspec.structs.force_setattr(self, "authenticated_at", auth_utc)
        if exp_utc is not self.expires_at:
            msgspec.structs.force_setattr(self, "expires_at", exp_utc)
        if not _is_strict_text(self.principal_id):
            msg = "StepUpGrantState.principal_id must be non-empty strict text"
            raise ValueError(msg)
        if not _is_strict_text(self.purpose):
            msg = "StepUpGrantState.purpose must be non-empty strict text"
            raise ValueError(msg)
        if not _valid_security_epoch(self.security_epoch):
            msg = "StepUpGrantState.security_epoch must be a non-negative 64-bit integer"
            raise ValueError(msg)
        if len(self.grant_digest) != _SHA256_DIGEST_BYTES:
            msg = f"StepUpGrantState.grant_digest must be {_SHA256_DIGEST_BYTES} bytes"
            raise ValueError(msg)
        if len(self.transport_digest) != _SHA256_DIGEST_BYTES:
            msg = f"StepUpGrantState.transport_digest must be {_SHA256_DIGEST_BYTES} bytes"
            raise ValueError(msg)
        lifetime = exp_utc - auth_utc
        if lifetime <= timedelta(0) or lifetime > MAX_STEP_UP_TTL:
            msg = "StepUpGrantState lifetime must be positive and at most 15 minutes"
            raise ValueError(msg)

    def evidence_traits(self) -> frozenset[str]:
        """Return assurance traits augmented with the verified ``purpose:<purpose>`` trait."""
        return self.traits | frozenset({f"purpose:{self.purpose}"})

    def __repr__(self) -> str:
        """Return a redacted representation omitting digest bytes."""
        return (
            f"StepUpGrantState(grant_digest=<redacted>, transport_digest=<redacted>, "
            f"principal_id={self.principal_id!r}, security_epoch={self.security_epoch}, "
            f"purpose={self.purpose!r}, expires_at={self.expires_at!r})"
        )


@runtime_checkable
class StepUpStore(Protocol):
    """Protocol for persisting and atomically consuming digest-only step-up grants."""

    async def put(self, record: StepUpGrantState) -> None:
        """Persist one unconsumed digest-only step-up grant."""
        ...

    async def consume(
        self,
        grant_digest: bytes,
        *,
        principal_id: str,
        security_epoch: int,
        purpose: str,
        transport_digest: bytes,
        now: datetime,
    ) -> StepUpGrantState | None:
        """Atomically consume and return ``record`` only when every binding matches and is unexpired."""
        ...


class MemoryStepUpStore:
    """Thread-safe in-memory ``StepUpStore`` with constant-time digest matching and atomic consumption."""

    __slots__ = ("_clock", "_lock", "_max_entries", "_records")

    def __init__(
        self,
        *,
        clock: Callable[[], datetime] | None = None,
        max_entries: int | None = None,
    ) -> None:
        """Initialize an empty in-memory step-up grant store.

        Args:
            clock: Callable returning timezone-aware UTC ``datetime``.
            max_entries: Optional upper bound on retained unconsumed grants.

        Raises:
            ImproperConfigurationError: When ``max_entries`` is non-positive or ``clock`` is not callable.
        """
        if max_entries is not None and (type(max_entries) is not int or max_entries < 1):
            msg = "MemoryStepUpStore.max_entries must be a positive integer"
            raise ImproperConfigurationError(msg)
        self._clock: Callable[[], datetime] = clock or _utc_now
        self._max_entries = max_entries
        self._records: dict[bytes, StepUpGrantState] = {}
        self._lock = threading.Lock()

    async def put(self, record: StepUpGrantState) -> None:
        """Store an unconsumed ``StepUpGrantState`` after purging expired entries."""
        now = _aware_utc(self._clock())
        with self._lock:
            self._prune_locked(now)
            if record.expires_at <= now:
                return
            if (
                record.grant_digest not in self._records
                and self._max_entries is not None
                and len(self._records) >= self._max_entries
            ):
                msg = "MemoryStepUpStore capacity reached"
                raise RuntimeError(msg)
            self._records[record.grant_digest] = record

    async def consume(
        self,
        grant_digest: bytes,
        *,
        principal_id: str,
        security_epoch: int,
        purpose: str,
        transport_digest: bytes,
        now: datetime,
    ) -> StepUpGrantState | None:
        """Atomically remove and return the grant only if every binding matches and ``now < expires_at``."""
        now_utc = _aware_utc(now)
        with self._lock:
            record = self._records.get(grant_digest)
            if record is None:
                return None
            if record.expires_at <= now_utc:
                del self._records[grant_digest]
                return None
            if (
                not hmac.compare_digest(record.grant_digest, grant_digest)
                or not hmac.compare_digest(record.transport_digest, transport_digest)
                or record.principal_id != principal_id
                or record.security_epoch != security_epoch
                or record.purpose != purpose
            ):
                return None
            del self._records[grant_digest]
            return record

    async def purge_expired(self, *, now: datetime | None = None) -> int:
        """Remove expired step-up grants and return the number pruned."""
        current = _aware_utc(self._clock() if now is None else now)
        with self._lock:
            return self._prune_locked(current)

    def __len__(self) -> int:
        """Return the number of currently stored step-up grants."""
        with self._lock:
            return len(self._records)

    def _prune_locked(self, now: datetime) -> int:
        """Delete expired records while holding ``self._lock``."""
        expired = [digest for digest, rec in self._records.items() if rec.expires_at <= now]
        for digest in expired:
            del self._records[digest]
        return len(expired)


class StepUpService:
    """Issue and single-use verify HMAC-SHA256 digest-only step-up authentication grants."""

    __slots__ = ("_clock", "_entropy", "_keys", "_store", "_ttl")

    def __init__(
        self,
        store: StepUpStore,
        *,
        secret: bytes | KeyRing | None = None,
        ttl: timedelta = DEFAULT_STEP_UP_TTL,
        clock: Callable[[], datetime] | None = None,
        entropy: Callable[[int], bytes] = secrets.token_bytes,
    ) -> None:
        """Initialize the step-up grant service.

        Args:
            store: Atomic ``StepUpStore`` persisting digest-only grant records.
            secret: Symmetric secret bytes (>= 32 bytes) or ``KeyRing`` for HMAC-SHA256 digests;
                defaults to a fresh 32-byte per-instance random key when omitted.
            ttl: Default grant lifetime; must be positive and at most 15 minutes.
            clock: Callable returning timezone-aware UTC ``datetime``.
            entropy: Random byte generator producing 32-byte opaque grant tokens.

        Raises:
            ImproperConfigurationError: When ``store``, ``secret``, ``ttl``, ``clock``, or ``entropy`` is invalid.
        """
        if ttl <= timedelta(0) or ttl > MAX_STEP_UP_TTL:
            msg = "StepUpService.ttl must be positive and at most 15 minutes"
            raise ImproperConfigurationError(msg)
        if secret is None:
            key_ring = KeyRing(os.urandom(32), min_length=32)
        elif isinstance(secret, KeyRing):
            key_ring = secret.derive(_STEP_UP_HKDF_INFO)
        else:
            key_ring = KeyRing(secret, min_length=32).derive(_STEP_UP_HKDF_INFO)
        self._store = store
        self._keys = key_ring
        self._ttl = ttl
        self._clock: Callable[[], datetime] = clock or _utc_now
        self._entropy = entropy

    @property
    def ttl(self) -> timedelta:
        """Default step-up grant lifetime."""
        return self._ttl

    async def issue(
        self,
        *,
        principal_id: str,
        security_epoch: int,
        purpose: str,
        transport_binding: bytes,
        methods: AbstractSet[str] = frozenset(),
        traits: AbstractSet[str] = frozenset(),
        authenticated_at: datetime | None = None,
        ttl: timedelta | None = None,
    ) -> StepUpCredential:
        """Issue and store a single-use digest-only step-up grant.

        Args:
            principal_id: Authenticated principal identifier.
            security_epoch: Current authoritative security epoch for the principal.
            purpose: Exact protected action name bound to the grant.
            transport_binding: Non-empty session or bearer-token binding bytes.
            methods: Verified authentication method identifiers (for example ``{"totp"}``).
            traits: Additional assurance traits carried into ``StepUpGrantState``.
            authenticated_at: Optional factor verification timestamp; must be fresh within ``ttl``.
            ttl: Optional per-grant lifetime override (bounded to ``<= 15 minutes``).

        Returns:
            A reveal-once ``StepUpCredential``.

        Raises:
            ValueError: When bindings, freshness, TTL, or entropy are invalid.
        """
        now = _aware_utc(self._clock())
        effective_ttl = self._ttl if ttl is None else ttl
        if effective_ttl <= timedelta(0) or effective_ttl > MAX_STEP_UP_TTL:
            msg = "Step-up grant ttl must be positive and at most 15 minutes"
            raise ValueError(msg)
        if not _is_strict_text(principal_id):
            msg = "Step-up principal_id must be non-empty strict text"
            raise ValueError(msg)
        if not _valid_security_epoch(security_epoch):
            msg = "Step-up security_epoch must be a non-negative 64-bit integer"
            raise ValueError(msg)
        if not _is_strict_text(purpose):
            msg = "Step-up purpose must be non-empty strict text"
            raise ValueError(msg)
        if not transport_binding:
            msg = "Step-up transport_binding must be non-empty bytes"
            raise ValueError(msg)
        if authenticated_at is not None:
            auth_utc = _aware_utc(authenticated_at)
            if auth_utc > now or now - auth_utc >= effective_ttl:
                msg = "Step-up factor evidence is stale or timestamped in the future"
                raise ValueError(msg)
        else:
            auth_utc = now
        raw_token = self._entropy(_STEP_UP_TOKEN_BYTES)
        if type(raw_token) is not bytes or len(raw_token) != _STEP_UP_TOKEN_BYTES:
            msg = f"StepUpService entropy must return {_STEP_UP_TOKEN_BYTES} bytes"
            raise ValueError(msg)
        token = _encode_token(raw_token)
        expires_at = min(now + effective_ttl, auth_utc + effective_ttl)
        grant_state = StepUpGrantState(
            grant_digest=_grant_digest(self._keys.primary, token),
            transport_digest=_transport_digest(self._keys.primary, transport_binding),
            principal_id=principal_id,
            security_epoch=security_epoch,
            purpose=purpose,
            methods=frozenset(methods),
            traits=frozenset(traits),
            authenticated_at=auth_utc,
            expires_at=expires_at,
        )
        await self._store.put(grant_state)
        return StepUpCredential(token=token, purpose=purpose, expires_at=expires_at)

    async def verify(
        self,
        token: str,
        *,
        principal_id: str,
        security_epoch: int,
        purpose: str,
        transport_binding: bytes,
    ) -> StepUpGrantState | None:
        """Atomically verify and consume one step-up grant matching every binding.

        Args:
            token: Reveal-once step-up credential presented by the caller.
            principal_id: Current authenticated principal identifier.
            security_epoch: Current authoritative security epoch.
            purpose: Expected protected action name.
            transport_binding: Current session or bearer-token binding bytes.

        Returns:
            The consumed ``StepUpGrantState`` on exact unexpired match, or ``None`` on any mismatch,
            expiry, replay, or backend failure.
        """
        if (
            not _is_strict_text(token)
            or not _is_strict_text(principal_id)
            or not _valid_security_epoch(security_epoch)
            or not _is_strict_text(purpose)
            or not transport_binding
        ):
            return None
        try:
            now = _aware_utc(self._clock())
            for key in self._keys.all_keys:
                consumed = await self._store.consume(
                    _grant_digest(key, token),
                    principal_id=principal_id,
                    security_epoch=security_epoch,
                    purpose=purpose,
                    transport_digest=_transport_digest(key, transport_binding),
                    now=now,
                )
                if consumed is not None:
                    return consumed
        except Exception:
            _logger.exception("Step-up grant verification failed for purpose %r", purpose)
            return None
        return None

    def __repr__(self) -> str:
        """Return a redacted representation omitting key material."""
        return f"StepUpService(store={type(self._store).__name__}, ttl={self._ttl!r})"


_SHA256_DIGEST_BYTES = 32
_STEP_UP_TOKEN_BYTES = 32
_MAX_CONTEXT_TEXT_BYTES = 512
_MAX_SECURITY_EPOCH = 9_223_372_036_854_775_807
_STEP_UP_HKDF_INFO = b"vertebra:step-up:hmac-v1"
_GRANT_DIGEST_DOMAIN = b"vertebra:step-up:grant\x00"
_TRANSPORT_DIGEST_DOMAIN = b"vertebra:step-up:transport\x00"
_logger = logging.getLogger(__name__)


def _utc_now() -> datetime:
    """Return the current timezone-aware UTC timestamp."""
    return datetime.now(UTC)


def _aware_utc(value: datetime) -> datetime:
    """Validate that ``value`` is timezone-aware and convert it to UTC."""
    if value.tzinfo is None or value.utcoffset() is None:
        msg = "Timestamp must be timezone-aware"
        raise ValueError(msg)
    return value.astimezone(UTC)


def _is_strict_text(value: str) -> bool:
    """Return True when ``value`` is bounded non-empty trimmed text without ASCII control characters."""
    if not value or value != value.strip() or len(value.encode("utf-8")) > _MAX_CONTEXT_TEXT_BYTES:
        return False
    return all(ord(ch) >= 32 and ord(ch) != 127 for ch in value)


def _valid_security_epoch(value: int) -> bool:
    """Return True when ``value`` is a non-negative 64-bit signed integer (excluding bool)."""
    return type(value) is int and 0 <= value <= _MAX_SECURITY_EPOCH


def _encode_token(raw: bytes) -> str:
    """Encode random token bytes as unpadded URL-safe Base64 ASCII."""
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _grant_digest(key: bytes, token: str) -> bytes:
    """Compute a domain-separated HMAC-SHA256 digest of ``token``."""
    return hmac.digest(key, _GRANT_DIGEST_DOMAIN + token.encode("utf-8"), hashlib.sha256)


def _transport_digest(key: bytes, transport_binding: bytes) -> bytes:
    """Compute a domain-separated HMAC-SHA256 digest of ``transport_binding``."""
    return hmac.digest(key, _TRANSPORT_DIGEST_DOMAIN + transport_binding, hashlib.sha256)
