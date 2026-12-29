"""Opaque API-key codec, digest-only store, coalesced usage buffering, lifecycle service, and mechanism."""

import asyncio
import hashlib
import hmac
import logging
import secrets
import threading
from collections import deque
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from datetime import datetime, timedelta
from typing import Any, Protocol, runtime_checkable

import msgspec

from vertebra.framework.auth._common import emit_auth_event
from vertebra.framework.security.events import NoOpSecurityEventSink, SecurityEventSink
from vertebra.framework.security.policy import (
    Authenticated,
    AuthenticationMechanism,
    InvalidCredentials,
    VerificationUnavailable,
)
from vertebra.framework.security.principal import (
    AuthenticationEvidence,
    CredentialRestrictions,
    NoCredentials,
    Principal,
)
from vertebra.framework.security.revocation import (
    _ASCII_CONTROL_LIMIT as ASCII_CONTROL_LIMIT,
)
from vertebra.framework.security.revocation import (
    _ASCII_DELETE as ASCII_DELETE,
)
from vertebra.framework.security.revocation import (
    _aware_utc as aware_utc,
)
from vertebra.framework.security.revocation import (
    _decode_b64url as decode_b64url,
)
from vertebra.framework.security.revocation import (
    _encode_b64url as encode_b64url,
)
from vertebra.framework.security.revocation import (
    _is_strict_text as is_strict_text,
)
from vertebra.framework.security.revocation import (
    _new_event_id as new_event_id,
)
from vertebra.framework.security.revocation import (
    _read_entropy,
)
from vertebra.framework.security.revocation import (
    _utc_now as utc_now,
)
from vertebra.framework.store_utils import maybe_await
from vertebra.typing import ImproperConfigurationError

__all__ = (
    "APIKeyClaims",
    "APIKeyCodec",
    "APIKeyConfig",
    "APIKeyGenerationError",
    "APIKeyProof",
    "APIKeyService",
    "APIKeyState",
    "APIKeyStore",
    "APIKeyUsageSink",
    "BufferedAPIKeyUsage",
    "IssuedAPIKey",
    "MemoryAPIKeyStore",
    "create_api_key_mechanism",
)


class APIKeyGenerationError(RuntimeError):
    """Raised when an API-key entropy source fails closed."""

    def __init__(self) -> None:
        """Initialize a stable secret-free generation error."""
        super().__init__("API-key generation unavailable")


class IssuedAPIKey(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Reveal-once opaque API key returned solely to the issuing caller."""

    key_id: str
    value: str

    def __post_init__(self) -> None:
        """Validate canonical ``<prefix>_<16-char key_id>_<43-char secret>`` formatting."""
        parts = _parse_key_value(self.value)
        if (
            parts is None
            or not _valid_prefix(parts[0])
            or parts[1] != self.key_id
            or decode_b64url(parts[1], expected_bytes=_KEY_ID_BYTES, expected_chars=_KEY_ID_CHARS) is None
            or decode_b64url(parts[2], expected_bytes=_SECRET_BYTES, expected_chars=_SECRET_CHARS) is None
        ):
            msg = "IssuedAPIKey value is not in canonical <prefix>_<key_id>_<secret> format"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Return a redacted representation that never reveals the raw key value."""
        return f"IssuedAPIKey(key_id={self.key_id!r}, value='<redacted>')"

    __str__ = __repr__


class APIKeyState(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Digest-only persisted API-key state carrying restrictions, expiry, revocation, and overlap window."""

    key_id: str
    subject_id: str
    digest: bytes
    restrictions: CredentialRestrictions = msgspec.field(default_factory=CredentialRestrictions)
    expires_at: datetime | None = None
    revoked_at: datetime | None = None
    overlap_until: datetime | None = None

    def __post_init__(self) -> None:
        """Validate lookup ID, subject, 32-byte digest, UTC timestamps, and overlap bounds."""
        exp_utc = aware_utc(self.expires_at) if self.expires_at is not None else None
        rev_utc = aware_utc(self.revoked_at) if self.revoked_at is not None else None
        ovl_utc = aware_utc(self.overlap_until) if self.overlap_until is not None else None
        valid_overlap = ovl_utc is None or (
            rev_utc is not None and ovl_utc >= rev_utc and (exp_utc is None or ovl_utc <= exp_utc)
        )
        raw_digest: object = self.digest
        if (
            decode_b64url(self.key_id, expected_bytes=_KEY_ID_BYTES, expected_chars=_KEY_ID_CHARS) is None
            or not is_strict_text(self.subject_id)
            or type(raw_digest) is not bytes
            or len(self.digest) != _DIGEST_BYTES
            or not valid_overlap
        ):
            msg = "APIKeyState contains invalid storage fields"
            raise ValueError(msg)
        if exp_utc is not self.expires_at:
            msgspec.structs.force_setattr(self, "expires_at", exp_utc)
        if rev_utc is not self.revoked_at:
            msgspec.structs.force_setattr(self, "revoked_at", rev_utc)
        if ovl_utc is not self.overlap_until:
            msgspec.structs.force_setattr(self, "overlap_until", ovl_utc)

    def is_valid_at(self, now: datetime) -> bool:
        """Return True when the key is neither expired nor revoked past its overlap grace window."""
        current = aware_utc(now)
        if self.expires_at is not None and current >= self.expires_at:
            return False
        if self.revoked_at is None or current < self.revoked_at:
            return True
        return self.overlap_until is not None and current <= self.overlap_until

    def __repr__(self) -> str:
        """Return a redacted representation omitting ``digest``."""
        return (
            f"APIKeyState(key_id={self.key_id!r}, subject_id={self.subject_id!r}, "
            f"digest=<redacted>, expires_at={self.expires_at!r}, revoked_at={self.revoked_at!r}, "
            f"overlap_until={self.overlap_until!r})"
        )


class APIKeyProof(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Canonical public lookup ID and domain-separated HMAC digest derived from a presented key."""

    key_id: str
    digest: bytes

    def __post_init__(self) -> None:
        """Validate 16-char lookup ID and 32-byte digest."""
        raw_digest: object = self.digest
        if (
            decode_b64url(self.key_id, expected_bytes=_KEY_ID_BYTES, expected_chars=_KEY_ID_CHARS) is None
            or type(raw_digest) is not bytes
            or len(self.digest) != _DIGEST_BYTES
        ):
            msg = "Invalid APIKeyProof"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Return a redacted representation omitting ``digest``."""
        return f"APIKeyProof(key_id={self.key_id!r}, digest=<redacted>)"


class APIKeyClaims(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Verified digest-free API-key identity and credential restrictions."""

    key_id: str
    subject_id: str
    restrictions: CredentialRestrictions = msgspec.field(default_factory=CredentialRestrictions)


class APIKeyCodec:
    """Mint and parse opaque ``<prefix>_<16-char key_id>_<43-char secret>`` API keys."""

    __slots__ = ("_comparator", "_entropy", "_pepper", "_prefix")

    def __init__(
        self,
        pepper: bytes | str,
        *,
        prefix: str = "vtb",
        entropy: Callable[[int], bytes] = secrets.token_bytes,
        comparator: Callable[[bytes, bytes], bool] = hmac.compare_digest,
    ) -> None:
        """Initialize the API-key codec with a strong pepper (>= 32 bytes) and alphanumeric prefix."""
        self._pepper = _validate_pepper_and_prefix(pepper, prefix, owner="APIKeyCodec")
        self._prefix = prefix
        self._entropy = entropy
        self._comparator = comparator

    @property
    def prefix(self) -> str:
        """Configured API-key prefix."""
        return self._prefix

    def issue(
        self,
        *,
        subject_id: str,
        restrictions: CredentialRestrictions | None = None,
        expires_at: datetime | None = None,
    ) -> tuple[IssuedAPIKey, APIKeyState]:
        """Generate a reveal-once ``IssuedAPIKey`` paired with its digest-only ``APIKeyState``."""
        key_id = encode_b64url(self._read_entropy(_KEY_ID_BYTES))
        secret = encode_b64url(self._read_entropy(_SECRET_BYTES))
        raw_value = f"{self._prefix}_{key_id}_{secret}"
        issued = IssuedAPIKey(key_id=key_id, value=raw_value)
        state = APIKeyState(
            key_id=key_id,
            subject_id=subject_id,
            digest=self._digest(key_id, secret),
            restrictions=restrictions if restrictions is not None else CredentialRestrictions(),
            expires_at=expires_at,
        )
        return issued, state

    def proof(self, value: object) -> APIKeyProof | None:
        """Parse ``value`` into an ``APIKeyProof``, or return ``None`` if malformed or wrong prefix."""
        parts = _parse_key_value(value)
        if parts is None:
            return None
        prefix, key_id, secret = parts
        if (
            prefix != self._prefix
            or decode_b64url(key_id, expected_bytes=_KEY_ID_BYTES, expected_chars=_KEY_ID_CHARS) is None
            or decode_b64url(secret, expected_bytes=_SECRET_BYTES, expected_chars=_SECRET_CHARS) is None
        ):
            return None
        return APIKeyProof(key_id=key_id, digest=self._digest(key_id, secret))

    def matches(self, proof: APIKeyProof, record: APIKeyState) -> bool:
        """Verify ``proof`` against ``record`` in constant time."""
        return proof.key_id == record.key_id and self._comparator(proof.digest, record.digest)

    def __repr__(self) -> str:
        """Return a redacted representation omitting the HMAC pepper."""
        return f"APIKeyCodec(prefix={self._prefix!r}, pepper=<redacted>)"

    def _read_entropy(self, length: int) -> bytes:
        return _read_entropy(
            self._entropy,
            length,
            error_cls=APIKeyGenerationError,
            require_exact_bytes=True,
            logger=_logger,
            log_message="API-key entropy source failed",
        )

    def _digest(self, key_id: str, secret: str) -> bytes:
        payload = _API_KEY_DOMAIN + key_id.encode("ascii") + b"\x00" + secret.encode("ascii")
        return hmac.digest(self._pepper, payload, hashlib.sha256)


@runtime_checkable
class APIKeyStore(Protocol):
    """Atomic digest-only persistence contract for opaque API keys."""

    async def get(self, key_id: str) -> APIKeyState | None:
        """Look up one digest-only key record by its 16-character ``key_id``."""
        ...

    async def create(self, record: APIKeyState) -> None:
        """Persist a new API-key record, rejecting duplicate ``key_id`` values."""
        ...

    async def rotate(
        self,
        *,
        current_key_id: str,
        replacement: APIKeyState,
        overlap_until: datetime | None,
        now: datetime,
    ) -> None:
        """Atomically create ``replacement`` and mark ``current_key_id`` revoked with optional overlap."""
        ...

    async def revoke(self, *, key_id: str, now: datetime) -> None:
        """Immediately revoke ``key_id`` and clear any remaining overlap window."""
        ...


class MemoryAPIKeyStore:
    """Thread-safe in-memory reference ``APIKeyStore`` supporting atomic overlap rotation and revocation."""

    __slots__ = ("_lock", "_records")

    def __init__(self) -> None:
        """Initialize an empty in-memory API-key store."""
        self._lock = threading.Lock()
        self._records: dict[str, APIKeyState] = {}

    async def get(self, key_id: str) -> APIKeyState | None:
        """Retrieve an API-key record by ``key_id``."""
        with self._lock:
            return self._records.get(key_id)

    async def create(self, record: APIKeyState) -> None:
        """Insert ``record``, raising ``ValueError`` if ``record.key_id`` already exists."""
        with self._lock:
            if record.key_id in self._records:
                msg = f"Duplicate API key_id: {record.key_id!r}"
                raise ValueError(msg)
            self._records[record.key_id] = record

    async def rotate(
        self,
        *,
        current_key_id: str,
        replacement: APIKeyState,
        overlap_until: datetime | None,
        now: datetime,
    ) -> None:
        """Atomically revoke ``current_key_id`` with capped overlap and persist ``replacement``."""
        current_time = aware_utc(now)
        requested_overlap = aware_utc(overlap_until) if overlap_until is not None else None
        with self._lock:
            current = self._records.get(current_key_id)
            if current is None:
                msg = f"Unknown API key_id: {current_key_id!r}"
                raise KeyError(msg)
            if current.revoked_at is not None:
                msg = f"API key {current_key_id!r} is already revoked"
                raise ValueError(msg)
            if current.subject_id != replacement.subject_id:
                msg = (
                    f"API key {current_key_id!r} belongs to subject {current.subject_id!r}, "
                    f"not {replacement.subject_id!r}"
                )
                raise ValueError(msg)
            if replacement.key_id in self._records:
                msg = f"Duplicate replacement API key_id: {replacement.key_id!r}"
                raise ValueError(msg)
            effective_overlap = requested_overlap
            if effective_overlap is not None:
                if effective_overlap < current_time:
                    effective_overlap = None
                elif current.expires_at is not None and effective_overlap > current.expires_at:
                    effective_overlap = current.expires_at
                    if effective_overlap < current_time:
                        effective_overlap = None
            updated_current = msgspec.structs.replace(
                current,
                revoked_at=current_time,
                overlap_until=effective_overlap,
            )
            self._records[current_key_id] = updated_current
            self._records[replacement.key_id] = replacement

    async def revoke(self, *, key_id: str, now: datetime) -> None:
        """Immediately revoke ``key_id`` with zero remaining overlap."""
        current_time = aware_utc(now)
        with self._lock:
            current = self._records.get(key_id)
            if current is None:
                return
            self._records[key_id] = msgspec.structs.replace(
                current,
                revoked_at=current_time,
                overlap_until=None,
            )


@runtime_checkable
class APIKeyUsageSink(Protocol):
    """Best-effort asynchronous sink for coalesced secret-free API-key usage timestamps."""

    async def record(self, *, key_id: str, used_at: datetime) -> None:
        """Persist one coalesced usage observation for ``key_id``."""
        ...


class BufferedAPIKeyUsage:
    """Bounded coalescing buffer that keeps usage persistence off the request authentication hot path."""

    __slots__ = (
        "_capacity",
        "_flush_waiters",
        "_flushing",
        "_interval",
        "_last_written",
        "_lock",
        "_pending",
        "_sink",
    )

    def __init__(
        self,
        sink: APIKeyUsageSink,
        *,
        interval: timedelta = timedelta(minutes=5),
        capacity: int = 1024,
    ) -> None:
        """Initialize the usage buffer with target sink, flush interval, and capacity bound."""
        _validate_usage_bounds(interval, capacity, owner="BufferedAPIKeyUsage")
        self._sink = sink
        self._interval = interval
        self._capacity = capacity
        self._lock = threading.Lock()
        self._flushing = False
        self._flush_waiters: deque[tuple[asyncio.AbstractEventLoop, asyncio.Future[None]]] = deque()
        self._pending: dict[str, datetime] = {}
        self._last_written: dict[str, datetime] = {}

    @property
    def pending_count(self) -> int:
        """Number of coalesced key observations awaiting flush."""
        with self._lock:
            return len(self._pending)

    def observe(self, key_id: str, used_at: datetime) -> None:
        """Record the latest usage timestamp for ``key_id`` without blocking or exceeding ``capacity``."""
        normalized = aware_utc(used_at)
        with self._lock:
            existing = self._pending.get(key_id)
            if existing is not None:
                if normalized > existing:
                    self._pending[key_id] = normalized
                return
            if len(self._pending) >= self._capacity:
                return
            self._pending[key_id] = normalized

    async def flush(self, *, force: bool = False) -> int:
        """Flush eligible observations to the sink without propagating sink failures."""
        await self._acquire_flush()
        try:
            with self._lock:
                snapshot = tuple(self._pending.items())
                last_written_map = dict(self._last_written)
            flushed = 0
            for key_id, used_at in snapshot:
                last_written = last_written_map.get(key_id)
                if not force and last_written is not None and used_at - last_written < self._interval:
                    continue
                try:
                    await self._sink.record(key_id=key_id, used_at=used_at)
                except Exception:
                    _logger.exception("API-key usage sink failed for key_id %r", key_id)
                else:
                    with self._lock:
                        previous = self._last_written.get(key_id)
                        if previous is None or used_at > previous:
                            self._last_written[key_id] = used_at
                        if self._pending.get(key_id) == used_at:
                            self._pending.pop(key_id, None)
                    flushed += 1
            with self._lock:
                timestamps = [used_at for _, used_at in snapshot]
                timestamps.extend(self._last_written.values())
                if timestamps:
                    cutoff = max(timestamps) - self._interval
                    expired_keys = [key for key, ts in self._last_written.items() if ts <= cutoff]
                    for key in expired_keys:
                        del self._last_written[key]
                if len(self._last_written) > self._capacity:
                    overflow = len(self._last_written) - self._capacity
                    oldest_keys = sorted(self._last_written, key=self._last_written.__getitem__)[:overflow]
                    for key in oldest_keys:
                        del self._last_written[key]
            return flushed
        finally:
            self._release_flush()

    async def close(self) -> None:
        """Force-flush every pending observation during shutdown."""
        await self.flush(force=True)

    async def _acquire_flush(self) -> None:
        while True:
            with self._lock:
                if not self._flushing:
                    self._flushing = True
                    return
                loop = asyncio.get_running_loop()
                waiter: asyncio.Future[None] = loop.create_future()
                self._flush_waiters.append((loop, waiter))
            try:
                await waiter
            except BaseException:
                with self._lock, suppress(ValueError):
                    self._flush_waiters.remove((loop, waiter))
                raise

    def _release_flush(self) -> None:
        with self._lock:
            self._flushing = False
            waiters = tuple(self._flush_waiters)
            self._flush_waiters.clear()
        for waiter_loop, waiter in waiters:
            if not waiter_loop.is_closed():
                with suppress(RuntimeError):
                    waiter_loop.call_soon_threadsafe(self._wake_waiter, waiter)

    @staticmethod
    def _wake_waiter(waiter: asyncio.Future[None]) -> None:
        if not waiter.done():
            waiter.set_result(None)


class APIKeyConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Configuration for API-key storage, pepper, header extraction, and usage buffering."""

    store: APIKeyStore
    pepper: bytes | str
    prefix: str = "vtb"
    header_name: str = "X-API-Key"
    accept_authorization_bearer: bool = False
    usage_sink: APIKeyUsageSink | None = None
    usage_write_interval: timedelta = timedelta(minutes=5)
    usage_buffer_capacity: int = 1024

    def __post_init__(self) -> None:
        """Validate pepper length, prefix, header name, and usage buffer limits."""
        _validate_pepper_and_prefix(self.pepper, self.prefix, owner="APIKeyConfig")
        if not _valid_header_name(self.header_name) or self.header_name.lower() == "authorization":
            msg = "APIKeyConfig.header_name must be a valid non-Authorization ASCII header name"
            raise ImproperConfigurationError(msg)
        _validate_usage_bounds(self.usage_write_interval, self.usage_buffer_capacity, owner="APIKeyConfig")

    def __repr__(self) -> str:
        """Return a redacted representation omitting ``pepper``."""
        return (
            f"APIKeyConfig(prefix={self.prefix!r}, header_name={self.header_name!r}, "
            f"accept_authorization_bearer={self.accept_authorization_bearer!r}, pepper=<redacted>)"
        )


class APIKeyService:
    """Issue, verify, rotate with grace overlap, revoke, and meter opaque API keys."""

    __slots__ = ("_clock", "_codec", "_config", "_event_ids", "_events", "_usage")

    def __init__(
        self,
        config: APIKeyConfig,
        *,
        clock: Callable[[], datetime] | None = None,
        entropy: Callable[[int], bytes] = secrets.token_bytes,
        events: SecurityEventSink | None = None,
        event_ids: Callable[[], str] | None = None,
    ) -> None:
        """Initialize the API-key lifecycle and verification service."""
        self._config = config
        self._codec = APIKeyCodec(config.pepper, prefix=config.prefix, entropy=entropy)
        self._clock: Callable[[], datetime] = clock or utc_now
        self._events: SecurityEventSink = events if events is not None else NoOpSecurityEventSink()
        self._event_ids: Callable[[], str] = event_ids or new_event_id
        self._usage: BufferedAPIKeyUsage | None = (
            BufferedAPIKeyUsage(
                config.usage_sink,
                interval=config.usage_write_interval,
                capacity=config.usage_buffer_capacity,
            )
            if config.usage_sink is not None
            else None
        )

    @property
    def config(self) -> APIKeyConfig:
        """Active ``APIKeyConfig``."""
        return self._config

    @property
    def codec(self) -> APIKeyCodec:
        """Bound ``APIKeyCodec`` instance."""
        return self._codec

    @property
    def usage(self) -> BufferedAPIKeyUsage | None:
        """Optional ``BufferedAPIKeyUsage`` buffer when ``usage_sink`` is configured."""
        return self._usage

    @property
    def clock(self) -> Callable[[], datetime]:
        """Configured clock callable returning timezone-aware UTC timestamps."""
        return self._clock

    async def issue(
        self,
        *,
        subject_id: str,
        restrictions: CredentialRestrictions | None = None,
        expires_at: datetime | None = None,
    ) -> IssuedAPIKey:
        """Mint one reveal-once API key and persist only its digest-only ``APIKeyState``."""
        now = aware_utc(self._clock())
        issued, record = self._codec.issue(subject_id=subject_id, restrictions=restrictions, expires_at=expires_at)
        await self._config.store.create(record)
        await emit_auth_event(
            self._events,
            event_id=self._event_ids(),
            occurred_at=now,
            operation="api_key.issue",
            outcome="created",
            account_id=subject_id,
            mechanism="api_key",
        )
        return issued

    async def verify(
        self,
        raw_key: str,
        *,
        now: datetime | None = None,
    ) -> tuple[APIKeyClaims, APIKeyState] | InvalidCredentials | VerificationUnavailable:
        """Verify ``raw_key`` enforcing digest match, expiry, revocation, and overlap grace windows."""
        proof = self._codec.proof(raw_key)
        if proof is None:
            return InvalidCredentials()
        try:
            record = await self._config.store.get(proof.key_id)
        except Exception:
            _logger.exception("API-key store lookup failed for key_id %r", proof.key_id)
            return VerificationUnavailable()
        if record is None or not self._codec.matches(proof, record):
            return InvalidCredentials()
        current = aware_utc(self._clock() if now is None else now)
        if not record.is_valid_at(current):
            return InvalidCredentials()
        if self._usage is not None:
            self._usage.observe(record.key_id, current)
        return APIKeyClaims(
            key_id=record.key_id, subject_id=record.subject_id, restrictions=record.restrictions
        ), record

    async def rotate(
        self,
        *,
        current_key_id: str,
        subject_id: str,
        restrictions: CredentialRestrictions | None = None,
        expires_at: datetime | None = None,
        overlap: timedelta = timedelta(0),
    ) -> IssuedAPIKey:
        """Atomically replace ``current_key_id`` with a new key and optional grace overlap window."""
        if type(overlap) is not timedelta or overlap < timedelta(0):
            raise ValueError("API-key rotation overlap must be a non-negative timedelta")
        now = aware_utc(self._clock())
        issued, replacement = self._codec.issue(subject_id=subject_id, restrictions=restrictions, expires_at=expires_at)
        overlap_until = now + overlap if overlap > timedelta(0) else None
        await self._config.store.rotate(
            current_key_id=current_key_id, replacement=replacement, overlap_until=overlap_until, now=now
        )
        await emit_auth_event(
            self._events,
            event_id=self._event_ids(),
            occurred_at=now,
            operation="api_key.rotate",
            outcome="rotated",
            account_id=subject_id,
            mechanism="api_key",
        )
        return issued

    async def revoke(self, key_id: str) -> None:
        """Immediately revoke ``key_id`` with no remaining grace overlap."""
        now = aware_utc(self._clock())
        await self._config.store.revoke(key_id=key_id, now=now)
        await emit_auth_event(
            self._events,
            event_id=self._event_ids(),
            occurred_at=now,
            operation="api_key.revoke",
            outcome="revoked",
            mechanism="api_key",
        )

    async def flush_usage(self, *, force: bool = False) -> int:
        """Flush buffered usage observations if a usage sink is configured."""
        if self._usage is None:
            return 0
        return await self._usage.flush(force=force)

    async def close(self) -> None:
        """Flush all pending usage observations during shutdown."""
        if self._usage is not None:
            await self._usage.close()


def create_api_key_mechanism(
    service: APIKeyService,
    *,
    name: str = "api_key",
    header_name: str | None = None,
    accept_authorization_bearer: bool | None = None,
    principal_resolver: Callable[[APIKeyClaims, APIKeyState], Awaitable[Principal[Any] | None] | Principal[Any] | None]
    | None = None,
    participates_by_default: bool = True,
    security_scheme_name: str = "APIKey",
) -> AuthenticationMechanism:
    """Create a header-credential ``AuthenticationMechanism`` backed by ``APIKeyService``.

    The returned descriptor declares ``header_credential=True`` and an OpenAPI ``apiKey`` header
    security scheme ready for ``SecurityPlugin`` and OpenAPI generation.
    """
    resolved_header = service.config.header_name if header_name is None else header_name
    if not _valid_header_name(resolved_header) or resolved_header.lower() == "authorization":
        msg = "create_api_key_mechanism header_name must be a valid non-Authorization ASCII header name"
        raise ImproperConfigurationError(msg)
    resolved_bearer = (
        service.config.accept_authorization_bearer
        if accept_authorization_bearer is None
        else accept_authorization_bearer
    )
    max_key_bytes = len(service.config.prefix) + 1 + _KEY_ID_CHARS + 1 + _SECRET_CHARS
    bearer_prefix = f"{service.config.prefix}_"
    header_lower = resolved_header.lower()

    async def _authenticate(
        request: Any,
    ) -> Authenticated[Principal[Any]] | InvalidCredentials | VerificationUnavailable | NoCredentials:
        extracted = _extract_api_key(
            request,
            header_lower=header_lower,
            max_key_bytes=max_key_bytes,
            accept_authorization_bearer=resolved_bearer,
            bearer_prefix=bearer_prefix,
        )
        if isinstance(extracted, (NoCredentials, InvalidCredentials)):
            return extracted
        authenticated_at = aware_utc(service.clock())
        verified = await service.verify(extracted, now=authenticated_at)
        if isinstance(verified, (InvalidCredentials, VerificationUnavailable)):
            return verified
        claims, record = verified
        if principal_resolver is not None:
            try:
                principal = await maybe_await(principal_resolver(claims, record))
            except Exception:
                _logger.exception("API-key principal resolver failed for key_id %r", claims.key_id)
                return VerificationUnavailable()
            if principal is None:
                return InvalidCredentials()
        else:
            principal = Principal(
                subject=claims.subject_id,
                claims={"api_key_id": claims.key_id},
            )
        evidence = AuthenticationEvidence(
            mechanism=name,
            slot=header_lower,
            authenticated_at=authenticated_at,
            expires_at=record.expires_at,
            methods=frozenset({"api_key"}),
        )
        return Authenticated(
            principal=principal,
            evidence=evidence,
            restrictions=(record.restrictions,),
        )

    return AuthenticationMechanism(
        name=name,
        authenticate=_authenticate,
        session_capable=False,
        header_credential=True,
        participates_by_default=participates_by_default,
        security_scheme={"type": "apiKey", "in": "header", "name": resolved_header},
        security_scheme_name=security_scheme_name,
        security_scheme_in="header",
    )


_KEY_ID_BYTES = 12
_KEY_ID_CHARS = 16
_SECRET_BYTES = 32
_SECRET_CHARS = 43
_DIGEST_BYTES = 32
_MINIMUM_PEPPER_BYTES = 32
_MAXIMUM_PREFIX_CHARS = 32
_MAXIMUM_USAGE_BUFFER_CAPACITY = 1_000_000
_API_KEY_DOMAIN = b"vertebra:api-key:v1\x00"
_PREFIX_ALPHABET = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789")
_logger = logging.getLogger(__name__)


def _validate_pepper_and_prefix(pepper: bytes | str, prefix: str, *, owner: str) -> bytes:
    raw_pepper = pepper.encode("utf-8") if isinstance(pepper, str) else bytes(pepper)
    if len(raw_pepper) < _MINIMUM_PEPPER_BYTES:
        raise ImproperConfigurationError(f"{owner} pepper must be at least {_MINIMUM_PEPPER_BYTES} bytes")
    if not _valid_prefix(prefix):
        raise ImproperConfigurationError(f"{owner} prefix must be 1 to 32 ASCII alphanumeric characters")
    return raw_pepper


def _validate_usage_bounds(interval: timedelta, capacity: int, *, owner: str) -> None:
    if type(interval) is not timedelta or interval <= timedelta(0):
        raise ImproperConfigurationError(f"{owner} usage interval must be a positive timedelta")
    if type(capacity) is not int or not 1 <= capacity <= _MAXIMUM_USAGE_BUFFER_CAPACITY:
        raise ImproperConfigurationError(
            f"{owner} usage capacity must be between 1 and {_MAXIMUM_USAGE_BUFFER_CAPACITY}"
        )


def _valid_prefix(value: object) -> bool:
    return (
        type(value) is str and 1 <= len(value) <= _MAXIMUM_PREFIX_CHARS and all(ch in _PREFIX_ALPHABET for ch in value)
    )


def _valid_header_name(value: object) -> bool:
    return type(value) is str and bool(value) and all(ch.isascii() and (ch.isalnum() or ch == "-") for ch in value)


def _parse_key_value(value: object) -> tuple[str, str, str] | None:
    if type(value) is not str:
        return None
    prefix, sep, remainder = value.partition("_")
    if not sep or len(remainder) != _KEY_ID_CHARS + 1 + _SECRET_CHARS or remainder[_KEY_ID_CHARS] != "_":
        return None
    return prefix, remainder[:_KEY_ID_CHARS], remainder[_KEY_ID_CHARS + 1 :]


def _get_header_values(request: Any, header_lower: str) -> list[str]:
    headers: Any = getattr(request, "headers", None)
    if headers is None and isinstance(request, Mapping):
        headers = request
    if headers is None:
        return []
    get_all: Any = getattr(headers, "get_all", None)
    if callable(get_all):
        raw_values: Any = get_all(header_lower)
        return [str(val) for val in raw_values]
    if isinstance(headers, Mapping):
        return [str(val) for key, val in headers.items() if str(key).lower() == header_lower]
    items_fn: Any = getattr(headers, "items", None)
    if callable(items_fn):
        raw_items: Any = items_fn()
        return [str(val) for key, val in raw_items if str(key).lower() == header_lower]
    return []


def _valid_header_token(value: str, *, max_bytes: int) -> bool:
    if not value or len(value.encode("utf-8")) > max_bytes or not value.isascii():
        return False
    return all(ord(ch) >= ASCII_CONTROL_LIMIT and ord(ch) != ASCII_DELETE and not ch.isspace() for ch in value)


def _extract_api_key(
    request: Any,
    *,
    header_lower: str,
    max_key_bytes: int,
    accept_authorization_bearer: bool,
    bearer_prefix: str,
) -> str | NoCredentials | InvalidCredentials:
    header_values = _get_header_values(request, header_lower)
    header_key: str | None = None
    if len(header_values) > 1:
        return InvalidCredentials()
    if len(header_values) == 1:
        candidate = header_values[0]
        if not _valid_header_token(candidate, max_bytes=max_key_bytes):
            return InvalidCredentials()
        header_key = candidate
    if not accept_authorization_bearer:
        return header_key if header_key is not None else NoCredentials()
    auth_values = _get_header_values(request, "authorization")
    if not auth_values:
        return header_key if header_key is not None else NoCredentials()
    if len(auth_values) > 1:
        return InvalidCredentials()
    auth_text = auth_values[0]
    if (
        not auth_text
        or not auth_text.isascii()
        or any(ord(ch) < ASCII_CONTROL_LIMIT or ord(ch) == ASCII_DELETE for ch in auth_text)
    ):
        return InvalidCredentials()
    scheme, sep, token = auth_text.partition(" ")
    if sep != " " or scheme.lower() != "bearer" or not token or any(ch.isspace() for ch in token):
        return InvalidCredentials() if header_key is not None else NoCredentials()
    if token.startswith(bearer_prefix):
        if len(token) > max_key_bytes:
            return InvalidCredentials()
        if header_key is not None and not hmac.compare_digest(header_key, token):
            return InvalidCredentials()
        return token
    return header_key if header_key is not None else NoCredentials()
