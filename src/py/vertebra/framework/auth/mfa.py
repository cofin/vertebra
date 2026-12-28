"""Pure-stdlib RFC 6238 TOTP MFA, recovery codes, and two-step MFA login challenges."""

import base64
import binascii
import hashlib
import hmac
import logging
import secrets
import struct
import threading
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, Protocol, cast, runtime_checkable
from urllib.parse import quote, urlencode

import msgspec

from vertebra.framework.auth._common import emit_auth_event, set_utc_field
from vertebra.framework.auth.accounts import (
    LocalAccountState,
    LoginMethod,
    LoginMethodStore,
    RevokeLoginMethodOutcome,
    RevokeLoginMethodStatus,
)
from vertebra.framework.security.crypto import ProtectedSecret, SecretProtector
from vertebra.framework.security.events import NoOpSecurityEventSink, SecurityEvent, SecurityEventSink
from vertebra.framework.security.operations import (
    LOGIN_MFA,
    MFA_RECOVERY_CONSUME,
    MFA_RECOVERY_REPLACE,
    MFA_TOTP_ENROLL,
    MFA_TOTP_REMOVE,
    MFA_TOTP_VERIFY,
)
from vertebra.framework.security.policy import InvalidCredentials, VerificationUnavailable
from vertebra.framework.security.principal import AssuranceTrait, AuthenticationEvidence
from vertebra.framework.security.revocation import (
    _ASCII_CONTROL_LIMIT as ASCII_CONTROL_LIMIT,
)
from vertebra.framework.security.revocation import (
    _aware_utc as aware_utc,
)
from vertebra.framework.security.revocation import (
    _encode_b64url as encode_b64url,
)
from vertebra.framework.security.revocation import (
    _ExpiryHeap,
)
from vertebra.framework.security.revocation import (
    _new_event_id as new_event_id,
)
from vertebra.framework.security.revocation import (
    _utc_now as utc_now,
)
from vertebra.framework.store_utils import maybe_await
from vertebra.typing import ImproperConfigurationError

__all__ = (
    "MFA_LOGIN_METHODS",
    "MFALoginChallenge",
    "MFALoginChallengeStore",
    "MFALoginService",
    "MFARequired",
    "MFAService",
    "MFAStore",
    "MemoryMFALoginChallengeStore",
    "MemoryMFAStore",
    "PendingTOTPEnrollment",
    "RecoveryCodeDigest",
    "RecoveryCodeGrant",
    "RecoveryCodePepper",
    "TOTPMethod",
    "TOTPPolicy",
    "TOTPProvisioningGrant",
    "generate_totp_secret",
    "provisioning_uri",
    "totp_code",
)

MFA_LOGIN_METHODS: frozenset[str] = frozenset({"totp", "recovery-code"})


def generate_totp_secret(length_bytes: int = 20) -> str:
    """Generate a cryptographically random RFC 4648 Base32 TOTP shared secret.

    Args:
        length_bytes: Number of random secret bytes (at least 20 bytes / 160 bits).

    Returns:
        Uppercase unpadded Base32-encoded secret string.

    Raises:
        ValueError: When ``length_bytes`` is fewer than 20 or greater than 64 bytes.
    """
    if type(length_bytes) is not int or not _MINIMUM_SECRET_BYTES <= length_bytes <= _MAXIMUM_SECRET_BYTES:
        msg = f"TOTP secret length must be between {_MINIMUM_SECRET_BYTES} and {_MAXIMUM_SECRET_BYTES} bytes"
        raise ValueError(msg)
    return base64.b32encode(secrets.token_bytes(length_bytes)).decode("ascii").rstrip("=")


def totp_code(
    secret: str | bytes,
    *,
    for_time: datetime | int | float | None = None,
    period: int = 30,
    digits: int = 6,
    algorithm: str = "sha1",
) -> str:
    """Compute an RFC 6238 TOTP code using only Python standard-library cryptography.

    Args:
        secret: Base32-encoded shared secret string or raw secret bytes.
        for_time: Timezone-aware ``datetime`` or Unix timestamp seconds; defaults to current UTC time.
        period: Time-step interval in seconds (1 to 300).
        digits: Number of decimal OTP digits (6 or 8).
        algorithm: Hash algorithm name (``"sha1"``, ``"sha256"``, or ``"sha512"``, case-insensitive).

    Returns:
        Zero-padded decimal TOTP string of exact length ``digits``.
    """
    _validate_totp_params(period=period, digits=digits)
    digest_fn = _resolve_totp_algorithm(algorithm)
    key_bytes = _decode_totp_secret(secret)
    timestamp = _resolve_timestamp(for_time)
    if timestamp < 0:
        raise ValueError("TOTP timestamp must be non-negative")
    return _hotp_code(key_bytes, int(timestamp) // period, digits=digits, digest_fn=digest_fn)


def provisioning_uri(
    secret: str,
    account_name: str,
    issuer: str,
    *,
    period: int = 30,
    digits: int = 6,
    algorithm: str = "sha1",
) -> str:
    """Build a standard ``otpauth://totp/...`` provisioning URI for authenticator apps.

    Args:
        secret: Base32-encoded TOTP secret string.
        account_name: Account label shown in the authenticator app (for example, user email).
        issuer: Service issuer name.
        period: Time-step interval in seconds (default 30).
        digits: OTP digit length (6 or 8).
        algorithm: Hash algorithm name (``"sha1"``, ``"sha256"``, or ``"sha512"``).

    Returns:
        RFC-compatible ``otpauth://totp/...`` URI string.
    """
    if not _is_strict_context_text(account_name) or not _is_strict_context_text(issuer):
        raise ValueError("provisioning_uri requires non-empty account_name and issuer")
    _decode_totp_secret(secret)
    _resolve_totp_algorithm(algorithm)
    _validate_totp_params(period=period, digits=digits)
    label = f"{quote(issuer, safe='')}:{quote(account_name, safe='')}"
    params = urlencode(
        {
            "secret": secret.strip().upper().rstrip("="),
            "issuer": issuer,
            "algorithm": algorithm.upper(),
            "digits": str(digits),
            "period": str(period),
        }
    )
    return f"otpauth://totp/{label}?{params}"


class TOTPPolicy(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Validated interoperable RFC 6238 TOTP configuration profile."""

    issuer: str = "Vertebra"
    digits: Literal[6, 8] = 6
    period: int = 30
    algorithm: Literal["sha1", "sha256", "sha512", "SHA1", "SHA256", "SHA512"] = "sha1"
    skew_steps: int = 1
    enrollment_ttl: timedelta = timedelta(minutes=10)

    def __post_init__(self) -> None:
        """Validate issuer text, OTP length, interval, algorithm, drift window, and enrollment TTL."""
        if not _is_strict_context_text(self.issuer):
            raise ImproperConfigurationError("TOTPPolicy.issuer must be non-empty control-free text")
        _validate_totp_params(period=self.period, digits=self.digits, error_cls=ImproperConfigurationError)
        raw_algorithm = cast("object", self.algorithm)
        if not isinstance(raw_algorithm, str) or raw_algorithm.lower() not in _TOTP_ALGORITHMS:
            raise ImproperConfigurationError("TOTPPolicy.algorithm must be sha1, sha256, or sha512")
        if type(self.skew_steps) is not int or not 0 <= self.skew_steps <= _MAXIMUM_SKEW_STEPS:
            raise ImproperConfigurationError(
                f"TOTPPolicy.skew_steps must be an integer between 0 and {_MAXIMUM_SKEW_STEPS}"
            )
        if self.enrollment_ttl <= timedelta(0) or self.enrollment_ttl > _MAXIMUM_ENROLLMENT_TTL:
            raise ImproperConfigurationError("TOTPPolicy.enrollment_ttl must be positive and at most one hour")


class PendingTOTPEnrollment(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Stored pending TOTP enrollment containing only an AEAD-protected secret."""

    enrollment_id: str
    method_id: str
    account_id: str
    protected_secret: ProtectedSecret
    policy: TOTPPolicy
    created_at: datetime
    expires_at: datetime

    def __post_init__(self) -> None:
        """Validate identifiers, UTC timestamps, and bounded enrollment lifetime."""
        created_utc = aware_utc(self.created_at)
        expires_utc = aware_utc(self.expires_at)
        if (
            not _is_strict_context_text(self.enrollment_id)
            or not _is_strict_context_text(self.method_id)
            or not _is_strict_context_text(self.account_id)
            or expires_utc <= created_utc
            or expires_utc - created_utc > _MAXIMUM_ENROLLMENT_TTL
        ):
            raise ValueError("PendingTOTPEnrollment requires valid identifiers and bounded lifetime")
        if created_utc is not self.created_at:
            msgspec.structs.force_setattr(self, "created_at", created_utc)
        if expires_utc is not self.expires_at:
            msgspec.structs.force_setattr(self, "expires_at", expires_utc)

    def __repr__(self) -> str:
        """Return a redacted representation omitting the encrypted secret envelope."""
        return (
            f"PendingTOTPEnrollment(enrollment_id={self.enrollment_id!r}, method_id={self.method_id!r}, "
            f"account_id={self.account_id!r}, expires_at={self.expires_at!r})"
        )


class TOTPMethod(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Active TOTP factor storing an encrypted secret and monotonic replay-protection counter."""

    method_id: str
    account_id: str
    protected_secret: ProtectedSecret
    policy: TOTPPolicy
    last_accepted_counter: int
    created_at: datetime
    last_used_at: datetime | None = None

    def __post_init__(self) -> None:
        """Validate identifiers, non-negative monotonic counter, and UTC timestamps."""
        created_utc = aware_utc(self.created_at)
        last_used_utc = aware_utc(self.last_used_at) if self.last_used_at is not None else None
        if (
            not _is_strict_context_text(self.method_id)
            or not _is_strict_context_text(self.account_id)
            or type(self.last_accepted_counter) is not int
            or self.last_accepted_counter < 0
        ):
            raise ValueError("TOTPMethod requires valid identifiers and a non-negative last_accepted_counter")
        if created_utc is not self.created_at:
            msgspec.structs.force_setattr(self, "created_at", created_utc)
        if last_used_utc is not self.last_used_at:
            msgspec.structs.force_setattr(self, "last_used_at", last_used_utc)

    def __repr__(self) -> str:
        """Return a redacted representation omitting the encrypted secret envelope."""
        return (
            f"TOTPMethod(method_id={self.method_id!r}, account_id={self.account_id!r}, "
            f"last_accepted_counter={self.last_accepted_counter!r})"
        )


class TOTPProvisioningGrant(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Reveal-once TOTP enrollment response carrying the ``otpauth://`` provisioning URI."""

    enrollment_id: str
    method_id: str
    provisioning_uri: str
    expires_at: datetime

    def __post_init__(self) -> None:
        """Normalize ``expires_at`` to UTC."""
        set_utc_field(self, "expires_at", self.expires_at)

    def __repr__(self) -> str:
        """Return a redacted representation that never leaks the TOTP provisioning URI or secret."""
        return (
            f"TOTPProvisioningGrant(enrollment_id={self.enrollment_id!r}, method_id={self.method_id!r}, "
            f"provisioning_uri=<redacted>, expires_at={self.expires_at!r})"
        )


class RecoveryCodePepper(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Versioned HMAC-SHA256 pepper (>= 32 bytes) for digest-only recovery code storage."""

    key: bytes
    key_version: str = "v1"

    def __post_init__(self) -> None:
        """Validate pepper version label and minimum 32-byte key length."""
        raw_key: object = self.key
        if (
            not _is_strict_context_text(self.key_version)
            or "_" in self.key_version
            or len(self.key_version) > _MAXIMUM_PEPPER_VERSION_LENGTH
            or type(raw_key) is not bytes
            or len(self.key) < _MINIMUM_PEPPER_BYTES
        ):
            msg = "RecoveryCodePepper requires a short underscore-free version and at least 32 key bytes"
            raise ImproperConfigurationError(msg)

    def __repr__(self) -> str:
        """Return a redacted representation omitting secret key bytes."""
        return f"RecoveryCodePepper(key_version={self.key_version!r}, key=<redacted>)"


class RecoveryCodeDigest(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Stored single-use recovery code HMAC-SHA256 digest bound to an account."""

    account_id: str
    pepper_version: str
    digest: bytes

    def __post_init__(self) -> None:
        """Validate account identifier, pepper version, and exact 32-byte digest length."""
        raw_digest: object = self.digest
        if (
            not _is_strict_context_text(self.account_id)
            or not _is_strict_context_text(self.pepper_version)
            or type(raw_digest) is not bytes
            or len(self.digest) != _SHA256_DIGEST_BYTES
        ):
            msg = "RecoveryCodeDigest requires valid account_id, pepper_version, and 32-byte digest"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Return a redacted representation omitting digest bytes."""
        return (
            f"RecoveryCodeDigest(account_id={self.account_id!r}, "
            f"pepper_version={self.pepper_version!r}, digest=<redacted>)"
        )


class RecoveryCodeGrant(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Reveal-once recovery-code grant returned only upon generation or replacement."""

    codes: tuple[str, ...]

    def __repr__(self) -> str:
        """Return a redacted representation hiding plaintext recovery codes."""
        return f"RecoveryCodeGrant(count={len(self.codes)}, codes=<redacted>)"


@runtime_checkable
class MFAStore(Protocol):
    """Persistence contract for TOTP enrollments, active TOTP methods, and recovery code digests."""

    async def create_totp_enrollment(self, enrollment: PendingTOTPEnrollment) -> None:
        """Store one pending TOTP enrollment."""
        ...

    async def get_totp_enrollment(self, enrollment_id: str) -> PendingTOTPEnrollment | None:
        """Retrieve a pending enrollment by identifier."""
        ...

    async def activate_totp(
        self,
        account_id: str,
        enrollment_id: str,
        *,
        accepted_counter: int,
        login_method: LoginMethod,
        event: SecurityEvent,
        now: datetime,
    ) -> TOTPMethod | None:
        """Atomically consume a pending enrollment and persist the active TOTP method."""
        ...

    async def get_totp_method(self, account_id: str, method_id: str) -> TOTPMethod | None:
        """Load an active TOTP method owned by ``account_id``."""
        ...

    async def list_totp_methods(self, account_id: str) -> tuple[TOTPMethod, ...]:
        """Return all active TOTP methods owned by ``account_id``."""
        ...

    async def advance_totp_counter(self, method_id: str, *, accepted_counter: int, now: datetime) -> bool:
        """Atomically advance ``last_accepted_counter`` only when ``accepted_counter`` is strictly greater."""
        ...

    async def remove_totp_method(
        self,
        account_id: str,
        method_id: str,
        *,
        now: datetime,
        event: SecurityEvent,
    ) -> bool:
        """Remove an active TOTP method owned by ``account_id``."""
        ...

    async def replace_recovery_codes(
        self,
        account_id: str,
        codes: tuple[RecoveryCodeDigest, ...],
        *,
        now: datetime,
    ) -> None:
        """Atomically replace all stored recovery-code digests for ``account_id``."""
        ...

    async def consume_recovery_code(self, account_id: str, digest: bytes, *, now: datetime) -> bool:
        """Atomically match in constant time and delete one unused recovery-code digest."""
        ...


class MemoryMFAStore:
    """Thread-safe in-memory reference ``MFAStore`` with monotonic replay and constant-time recovery checks."""

    __slots__ = (
        "_enrollment_expiry",
        "_enrollments",
        "_events",
        "_lock",
        "_max_enrollments",
        "_methods",
        "_methods_by_account",
        "_recovery_codes",
    )

    def __init__(self, *, max_enrollments: int = 10_000) -> None:
        """Initialize empty in-memory enrollment, method, and recovery-code tables."""
        if type(max_enrollments) is not int or max_enrollments < 1:
            raise ValueError("MemoryMFAStore.max_enrollments must be a positive integer")
        self._lock = threading.Lock()
        self._max_enrollments = max_enrollments
        self._enrollments: dict[str, PendingTOTPEnrollment] = {}
        self._enrollment_expiry: _ExpiryHeap[str, datetime] = _ExpiryHeap()
        self._methods: dict[str, TOTPMethod] = {}
        self._methods_by_account: dict[str, set[str]] = {}
        self._recovery_codes: dict[str, list[RecoveryCodeDigest]] = {}
        self._events: list[SecurityEvent] = []

    @property
    def events(self) -> tuple[SecurityEvent, ...]:
        """Snapshot of durable MFA events committed to the store."""
        with self._lock:
            return tuple(self._events)

    async def create_totp_enrollment(self, enrollment: PendingTOTPEnrollment) -> None:
        """Persist a pending TOTP enrollment, pruning expired rows and evicting the earliest-expiring entry at capacity."""
        with self._lock:
            self._enrollment_expiry.put(
                enrollment.enrollment_id,
                enrollment.expires_at,
                now=enrollment.created_at,
                max_size=self._max_enrollments,
                already_present=enrollment.enrollment_id in self._enrollments,
                live_count=lambda: len(self._enrollments),
                get_expiry=lambda k: e.expires_at if (e := self._enrollments.get(k)) is not None else None,
                remove=lambda k: self._enrollments.pop(k, None),
                store=lambda: self._enrollments.__setitem__(enrollment.enrollment_id, enrollment),
                live_items=lambda: ((e.expires_at, k) for k, e in self._enrollments.items()),
            )

    async def get_totp_enrollment(self, enrollment_id: str) -> PendingTOTPEnrollment | None:
        """Retrieve a pending TOTP enrollment by ID."""
        with self._lock:
            return self._enrollments.get(enrollment_id)

    async def activate_totp(
        self,
        account_id: str,
        enrollment_id: str,
        *,
        accepted_counter: int,
        login_method: LoginMethod,
        event: SecurityEvent,
        now: datetime,
    ) -> TOTPMethod | None:
        """Atomically consume the enrollment and activate the TOTP method with initial ``accepted_counter``."""
        _ = login_method
        current = aware_utc(now)
        with self._lock:
            self._enrollment_expiry.prune(
                current,
                get_expiry=lambda k: e.expires_at if (e := self._enrollments.get(k)) is not None else None,
                remove=lambda k: self._enrollments.pop(k, None),
            )
            enrollment = self._enrollments.get(enrollment_id)
            if enrollment is None or enrollment.account_id != account_id or enrollment.expires_at <= current:
                return None
            del self._enrollments[enrollment_id]
            self._enrollment_expiry.compact_if_needed(
                len(self._enrollments), lambda: ((e.expires_at, k) for k, e in self._enrollments.items())
            )
            method = TOTPMethod(
                method_id=enrollment.method_id,
                account_id=account_id,
                protected_secret=enrollment.protected_secret,
                policy=enrollment.policy,
                last_accepted_counter=accepted_counter,
                created_at=current,
                last_used_at=current,
            )
            self._methods[method.method_id] = method
            self._methods_by_account.setdefault(account_id, set()).add(method.method_id)
            self._events.append(event)
            return method

    async def get_totp_method(self, account_id: str, method_id: str) -> TOTPMethod | None:
        """Load an active TOTP method only if it belongs to ``account_id``."""
        with self._lock:
            method = self._methods.get(method_id)
            if method is None or method.account_id != account_id:
                return None
            return method

    async def list_totp_methods(self, account_id: str) -> tuple[TOTPMethod, ...]:
        """Return all active TOTP methods for ``account_id`` sorted by ``method_id``."""
        with self._lock:
            method_ids = self._methods_by_account.get(account_id)
            if not method_ids:
                return ()
            return tuple(self._methods[mid] for mid in sorted(method_ids) if mid in self._methods)

    async def advance_totp_counter(self, method_id: str, *, accepted_counter: int, now: datetime) -> bool:
        """Atomically advance ``last_accepted_counter`` only when ``accepted_counter`` is strictly greater."""
        current = aware_utc(now)
        with self._lock:
            method = self._methods.get(method_id)
            if method is None or accepted_counter <= method.last_accepted_counter:
                return False
            self._methods[method_id] = msgspec.structs.replace(
                method,
                last_accepted_counter=accepted_counter,
                last_used_at=current,
            )
            return True

    async def remove_totp_method(
        self,
        account_id: str,
        method_id: str,
        *,
        now: datetime,
        event: SecurityEvent,
    ) -> bool:
        """Remove an active TOTP method belonging to ``account_id``."""
        aware_utc(now)
        with self._lock:
            method = self._methods.get(method_id)
            if method is None or method.account_id != account_id:
                return False
            del self._methods[method_id]
            account_methods = self._methods_by_account.get(account_id)
            if account_methods is not None:
                account_methods.discard(method_id)
                if not account_methods:
                    del self._methods_by_account[account_id]
            self._events.append(event)
            return True

    async def replace_recovery_codes(
        self,
        account_id: str,
        codes: tuple[RecoveryCodeDigest, ...],
        *,
        now: datetime,
    ) -> None:
        """Atomically replace all stored recovery-code digests for ``account_id``."""
        aware_utc(now)
        with self._lock:
            self._recovery_codes[account_id] = list(codes)

    async def consume_recovery_code(self, account_id: str, digest: bytes, *, now: datetime) -> bool:
        """Compare ``digest`` in constant time across stored recovery codes and consume the match."""
        aware_utc(now)
        with self._lock:
            stored = self._recovery_codes.get(account_id)
            if not stored:
                return False
            match_index = -1
            for index, entry in enumerate(stored):
                if hmac.compare_digest(entry.digest, digest):
                    match_index = index
            if match_index < 0:
                return False
            stored.pop(match_index)
            return True


class MFAService:
    """Orchestrate protected RFC 6238 TOTP enrollment, replay-safe verification, and recovery codes."""

    __slots__ = (
        "_clock",
        "_event_ids",
        "_events",
        "_identifiers",
        "_login_methods",
        "_policy",
        "_recovery_code_count",
        "_recovery_entropy",
        "_recovery_peppers",
        "_secret_generator",
        "_secret_protector",
        "_store",
    )

    def __init__(
        self,
        store: MFAStore,
        secret_protector: SecretProtector,
        *,
        policy: TOTPPolicy | None = None,
        recovery_peppers: Sequence[RecoveryCodePepper] = (),
        recovery_code_count: int = 10,
        login_methods: LoginMethodStore | None = None,
        events: SecurityEventSink | None = None,
        clock: Callable[[], datetime] | None = None,
        secret_generator: Callable[[], str] | None = None,
        identifiers: Callable[[], str] | None = None,
        recovery_entropy: Callable[[int], bytes] = secrets.token_bytes,
        event_ids: Callable[[], str] | None = None,
    ) -> None:
        """Initialize the MFA service with store, secret protector, TOTP policy, and recovery peppers."""
        peppers = tuple(recovery_peppers)
        if len({pepper.key_version for pepper in peppers}) != len(peppers):
            msg = "MFAService.recovery_peppers must have distinct key_version values"
            raise ImproperConfigurationError(msg)
        if type(recovery_code_count) is not int or not 1 <= recovery_code_count <= _MAXIMUM_RECOVERY_CODE_COUNT:
            msg = f"MFAService.recovery_code_count must be between 1 and {_MAXIMUM_RECOVERY_CODE_COUNT}"
            raise ImproperConfigurationError(msg)
        self._store = store
        self._secret_protector = secret_protector
        self._policy = policy if policy is not None else TOTPPolicy()
        self._recovery_peppers = peppers
        self._recovery_code_count = recovery_code_count
        self._login_methods = login_methods
        self._events: SecurityEventSink = events if events is not None else NoOpSecurityEventSink()
        self._clock: Callable[[], datetime] = clock or utc_now
        self._secret_generator: Callable[[], str] = secret_generator or generate_totp_secret
        self._identifiers: Callable[[], str] = identifiers or _new_identifier
        self._recovery_entropy = recovery_entropy
        self._event_ids: Callable[[], str] = event_ids or new_event_id

    @property
    def policy(self) -> TOTPPolicy:
        """Active ``TOTPPolicy`` used for new enrollments."""
        return self._policy

    @property
    def store(self) -> MFAStore:
        """Backing ``MFAStore`` instance."""
        return self._store

    async def enroll_totp(
        self,
        account_id: str,
        *,
        account_name: str,
        now: datetime | None = None,
    ) -> TOTPProvisioningGrant | VerificationUnavailable:
        """Generate an encrypted pending TOTP enrollment and return its reveal-once provisioning URI."""
        try:
            occurred_at = aware_utc(self._clock() if now is None else now)
            enrollment_id = self._identifiers()
            method_id = self._identifiers()
            secret = self._secret_generator()
            _decode_totp_secret(secret)
            key_version = self._secret_protector.active_key_version
            aad = _totp_aad(account_id, method_id, key_version)
            protected = cast(
                "ProtectedSecret",
                await maybe_await(self._secret_protector.protect(secret.encode("ascii"), associated_data=aad)),
            )
            if protected.key_version != key_version:
                return VerificationUnavailable()
            pending = PendingTOTPEnrollment(
                enrollment_id=enrollment_id,
                method_id=method_id,
                account_id=account_id,
                protected_secret=protected,
                policy=self._policy,
                created_at=occurred_at,
                expires_at=occurred_at + self._policy.enrollment_ttl,
            )
            uri = provisioning_uri(
                secret,
                account_name=account_name,
                issuer=self._policy.issuer,
                period=self._policy.period,
                digits=self._policy.digits,
                algorithm=self._policy.algorithm,
            )
            await self._store.create_totp_enrollment(pending)
        except Exception:
            _logger.exception("TOTP enrollment failed for account %r", account_id)
            return VerificationUnavailable()
        await emit_auth_event(
            self._events,
            event_id=self._event_ids(),
            occurred_at=occurred_at,
            operation=MFA_TOTP_ENROLL,
            outcome="created",
            account_id=account_id,
            mechanism="totp",
        )
        return TOTPProvisioningGrant(
            enrollment_id=enrollment_id,
            method_id=method_id,
            provisioning_uri=uri,
            expires_at=pending.expires_at,
        )

    async def confirm_totp_enrollment(
        self,
        account_id: str,
        enrollment_id: str,
        code: str,
        *,
        now: datetime | None = None,
    ) -> TOTPMethod | InvalidCredentials | VerificationUnavailable:
        """Verify an initial TOTP code and atomically activate the enrolled method."""
        try:
            occurred_at = aware_utc(self._clock() if now is None else now)
            enrollment = await self._store.get_totp_enrollment(enrollment_id)
            if enrollment is None or enrollment.account_id != account_id or enrollment.expires_at <= occurred_at:
                return InvalidCredentials()
            secret = await self._recover_secret(account_id, enrollment.method_id, enrollment.protected_secret)
            counter = _matched_totp_counter(secret, code, occurred_at, enrollment.policy)
            if counter is None:
                return InvalidCredentials()
            login_method = LoginMethod(method_id=enrollment.method_id, kind="totp", created_at=occurred_at)
            event = SecurityEvent(
                event_id=self._event_ids(),
                occurred_at=occurred_at,
                operation=MFA_TOTP_ENROLL,
                outcome="activated",
                account_id=account_id,
                mechanism="totp",
            )
            method = await self._store.activate_totp(
                account_id,
                enrollment_id,
                accepted_counter=counter,
                login_method=login_method,
                event=event,
                now=occurred_at,
            )
            if method is not None and self._login_methods is not None:
                await self._login_methods.register_login_method(account_id, login_method, event=event)
        except Exception:
            _logger.exception("TOTP enrollment confirmation failed for account %r", account_id)
            return VerificationUnavailable()
        if method is None:
            return InvalidCredentials()
        await emit_auth_event(
            self._events,
            event_id=self._event_ids(),
            occurred_at=occurred_at,
            operation=MFA_TOTP_ENROLL,
            outcome="activated",
            account_id=account_id,
            mechanism="totp",
        )
        return method

    async def verify_totp(
        self,
        account_id: str,
        code: str,
        *,
        method_id: str | None = None,
        now: datetime | None = None,
    ) -> AuthenticationEvidence | InvalidCredentials | VerificationUnavailable:
        """Verify a TOTP code against one or all active methods while rejecting replayed counters."""
        try:
            occurred_at = aware_utc(self._clock() if now is None else now)
            if method_id is not None:
                candidate = await self._store.get_totp_method(account_id, method_id)
                methods: tuple[TOTPMethod, ...] = (candidate,) if candidate is not None else ()
            else:
                methods = await self._store.list_totp_methods(account_id)
        except Exception:
            _logger.exception("TOTP method lookup failed for account %r", account_id)
            return VerificationUnavailable()
        if not methods:
            return InvalidCredentials()
        unavailable = False
        for method in methods:
            try:
                secret = await self._recover_secret(account_id, method.method_id, method.protected_secret)
                counter = _matched_totp_counter(secret, code, occurred_at, method.policy)
                if counter is None or counter <= method.last_accepted_counter:
                    continue
                advanced = await self._store.advance_totp_counter(
                    method.method_id, accepted_counter=counter, now=occurred_at
                )
                if not advanced:
                    continue
            except Exception:
                _logger.exception("TOTP verification failed for method %r", method.method_id)
                unavailable = True
                continue
            await emit_auth_event(
                self._events,
                event_id=self._event_ids(),
                occurred_at=occurred_at,
                operation=MFA_TOTP_VERIFY,
                outcome="verified",
                account_id=account_id,
                mechanism="totp",
            )
            return AuthenticationEvidence(
                mechanism="totp",
                slot="mfa",
                authenticated_at=occurred_at,
                methods=frozenset({"totp"}),
                traits=frozenset({AssuranceTrait.USER_VERIFIED}),
                amr=("otp",),
            )
        return VerificationUnavailable() if unavailable else InvalidCredentials()

    async def generate_recovery_codes(
        self,
        account_id: str,
        *,
        count: int | None = None,
        now: datetime | None = None,
    ) -> RecoveryCodeGrant | VerificationUnavailable:
        """Mint and atomically replace all single-use recovery codes for ``account_id``."""
        target_count = self._recovery_code_count if count is None else count
        if (
            not self._recovery_peppers
            or type(target_count) is not int
            or not 1 <= target_count <= _MAXIMUM_RECOVERY_CODE_COUNT
        ):
            return VerificationUnavailable()
        try:
            occurred_at = aware_utc(self._clock() if now is None else now)
            active_pepper = self._recovery_peppers[0]
            codes = _mint_recovery_codes(active_pepper.key_version, target_count, self._recovery_entropy)
            digests = tuple(
                RecoveryCodeDigest(
                    account_id=account_id,
                    pepper_version=active_pepper.key_version,
                    digest=_recovery_code_digest(active_pepper, account_id, code),
                )
                for code in codes
            )
            await self._store.replace_recovery_codes(account_id, digests, now=occurred_at)
        except Exception:
            _logger.exception("Recovery code generation failed for account %r", account_id)
            return VerificationUnavailable()
        await emit_auth_event(
            self._events,
            event_id=self._event_ids(),
            occurred_at=occurred_at,
            operation=MFA_RECOVERY_REPLACE,
            outcome="updated",
            account_id=account_id,
            mechanism="recovery-code",
        )
        return RecoveryCodeGrant(codes=codes)

    async def replace_recovery_codes(
        self,
        account_id: str,
        *,
        count: int | None = None,
        now: datetime | None = None,
    ) -> RecoveryCodeGrant | VerificationUnavailable:
        """Atomically rotate and reveal a fresh set of recovery codes, invalidating all prior codes."""
        return await self.generate_recovery_codes(account_id, count=count, now=now)

    async def consume_recovery_code(
        self,
        account_id: str,
        code: str,
        *,
        now: datetime | None = None,
    ) -> AuthenticationEvidence | InvalidCredentials | VerificationUnavailable:
        """Verify and atomically consume one single-use recovery code."""
        try:
            occurred_at = aware_utc(self._clock() if now is None else now)
            version = _parse_recovery_code_version(code)
            pepper = next((candidate for candidate in self._recovery_peppers if candidate.key_version == version), None)
            if pepper is None:
                return InvalidCredentials()
            digest = _recovery_code_digest(pepper, account_id, code)
            consumed = await self._store.consume_recovery_code(account_id, digest, now=occurred_at)
        except (TypeError, ValueError):
            return InvalidCredentials()
        except Exception:
            _logger.exception("Recovery code consumption failed for account %r", account_id)
            return VerificationUnavailable()
        if not consumed:
            return InvalidCredentials()
        await emit_auth_event(
            self._events,
            event_id=self._event_ids(),
            occurred_at=occurred_at,
            operation=MFA_RECOVERY_CONSUME,
            outcome="verified",
            account_id=account_id,
            mechanism="recovery-code",
        )
        return AuthenticationEvidence(
            mechanism="recovery-code",
            slot="mfa",
            authenticated_at=occurred_at,
            methods=frozenset({"recovery-code"}),
            traits=frozenset({AssuranceTrait.USER_VERIFIED}),
            amr=("otp",),
        )

    async def remove_totp_method(
        self,
        account_id: str,
        method_id: str,
        *,
        require_remaining: bool = False,
        now: datetime | None = None,
    ) -> RevokeLoginMethodOutcome | VerificationUnavailable:
        """Remove an active TOTP method and emit a ``MFA_TOTP_REMOVE`` security event."""
        try:
            occurred_at = aware_utc(self._clock() if now is None else now)
            event = SecurityEvent(
                event_id=self._event_ids(),
                occurred_at=occurred_at,
                operation=MFA_TOTP_REMOVE,
                outcome="revoked",
                account_id=account_id,
                mechanism="totp",
            )
            if self._login_methods is not None:
                outcome = await self._login_methods.revoke_login_method(
                    account_id, method_id, require_remaining=require_remaining, event=event
                )
                if outcome.status is not RevokeLoginMethodStatus.REVOKED:
                    return outcome
            removed = await self._store.remove_totp_method(account_id, method_id, now=occurred_at, event=event)
        except Exception:
            _logger.exception("Removing TOTP method %r failed", method_id)
            return VerificationUnavailable()
        if not removed and self._login_methods is None:
            return RevokeLoginMethodOutcome(RevokeLoginMethodStatus.NOT_FOUND)
        await emit_auth_event(
            self._events,
            event_id=self._event_ids(),
            occurred_at=occurred_at,
            operation=MFA_TOTP_REMOVE,
            outcome="revoked",
            account_id=account_id,
            mechanism="totp",
        )
        return RevokeLoginMethodOutcome(RevokeLoginMethodStatus.REVOKED)

    async def _recover_secret(self, account_id: str, method_id: str, protected: ProtectedSecret) -> str:
        aad = _totp_aad(account_id, method_id, protected.key_version)
        plaintext = cast("bytes", await maybe_await(self._secret_protector.unprotect(protected, associated_data=aad)))
        secret = plaintext.decode("ascii")
        _decode_totp_secret(secret)
        return secret


class MFARequired(msgspec.Struct, frozen=True, kw_only=True):
    """Sanitized login response indicating primary credentials succeeded and a second factor is required."""

    challenge: str
    account_id: str
    expires_at: datetime
    methods: frozenset[str] = MFA_LOGIN_METHODS
    code: str = "mfa_required"
    totp_method_ids: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Normalize ``expires_at`` to UTC."""
        set_utc_field(self, "expires_at", self.expires_at)

    def __repr__(self) -> str:
        """Return a redacted representation hiding the opaque MFA challenge token."""
        return (
            f"MFARequired(challenge=<redacted>, account_id={self.account_id!r}, "
            f"expires_at={self.expires_at!r}, methods={self.methods!r})"
        )


class MFALoginChallenge(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Digest-only pending MFA login challenge bound to account, epoch, and optional client key."""

    challenge_digest: bytes
    account_id: str
    security_epoch: int
    client_key: str | None
    issued_at: datetime
    expires_at: datetime

    def __post_init__(self) -> None:
        """Validate digest width, account/epoch bindings, and <= 10m lifetime."""
        issued_utc = aware_utc(self.issued_at)
        expires_utc = aware_utc(self.expires_at)
        raw_digest: object = self.challenge_digest
        if (
            type(raw_digest) is not bytes
            or len(self.challenge_digest) != _SHA256_DIGEST_BYTES
            or not _is_strict_context_text(self.account_id)
            or type(self.security_epoch) is not int
            or self.security_epoch < 0
            or (self.client_key is not None and not _is_strict_context_text(self.client_key))
            or expires_utc <= issued_utc
            or expires_utc - issued_utc > _MAXIMUM_MFA_LOGIN_TTL
        ):
            raise ValueError("MFALoginChallenge requires exact digest, identity, epoch, and <= 10m lifetime")
        if issued_utc is not self.issued_at:
            msgspec.structs.force_setattr(self, "issued_at", issued_utc)
        if expires_utc is not self.expires_at:
            msgspec.structs.force_setattr(self, "expires_at", expires_utc)

    def __repr__(self) -> str:
        """Return a redacted representation omitting ``challenge_digest``."""
        return (
            f"MFALoginChallenge(challenge_digest=<redacted>, account_id={self.account_id!r}, "
            f"security_epoch={self.security_epoch!r}, expires_at={self.expires_at!r})"
        )


@runtime_checkable
class MFALoginChallengeStore(Protocol):
    """Persistence contract for digest-only single-use MFA login challenges."""

    async def put(self, challenge: MFALoginChallenge) -> None:
        """Store one pending MFA login challenge."""
        ...

    async def consume(
        self,
        challenge_digest: bytes,
        *,
        account_id: str,
        security_epoch: int,
        now: datetime,
    ) -> MFALoginChallenge | None:
        """Atomically burn and return one unexpired challenge matching account and security epoch."""
        ...


class MemoryMFALoginChallengeStore:
    """Thread-safe in-memory ``MFALoginChallengeStore`` burning challenges on first lookup."""

    __slots__ = ("_challenges", "_expiry_heap", "_lock", "_max_challenges")

    def __init__(self, *, max_challenges: int = 10_000) -> None:
        """Initialize an empty bounded challenge table."""
        if type(max_challenges) is not int or max_challenges < 1:
            raise ValueError("MemoryMFALoginChallengeStore.max_challenges must be a positive integer")
        self._lock = threading.Lock()
        self._max_challenges = max_challenges
        self._challenges: dict[bytes, MFALoginChallenge] = {}
        self._expiry_heap: _ExpiryHeap[bytes, datetime] = _ExpiryHeap()

    async def put(self, challenge: MFALoginChallenge) -> None:
        """Persist ``challenge`` keyed by its HMAC digest, pruning expired rows and evicting the earliest-expiring entry at capacity."""
        with self._lock:
            self._expiry_heap.put(
                challenge.challenge_digest,
                challenge.expires_at,
                now=challenge.issued_at,
                max_size=self._max_challenges,
                already_present=challenge.challenge_digest in self._challenges,
                live_count=lambda: len(self._challenges),
                get_expiry=lambda k: e.expires_at if (e := self._challenges.get(k)) is not None else None,
                remove=lambda k: self._challenges.pop(k, None),
                store=lambda: self._challenges.__setitem__(challenge.challenge_digest, challenge),
                live_items=lambda: ((e.expires_at, k) for k, e in self._challenges.items()),
            )

    async def consume(
        self,
        challenge_digest: bytes,
        *,
        account_id: str,
        security_epoch: int,
        now: datetime,
    ) -> MFALoginChallenge | None:
        """Atomically burn the stored challenge matching ``challenge_digest`` and verify bindings."""
        current = aware_utc(now)
        with self._lock:
            self._expiry_heap.prune(
                current,
                get_expiry=lambda k: e.expires_at if (e := self._challenges.get(k)) is not None else None,
                remove=lambda k: self._challenges.pop(k, None),
            )
            record = self._challenges.get(challenge_digest)
            if record is None or not hmac.compare_digest(record.challenge_digest, challenge_digest):
                return None
            del self._challenges[challenge_digest]
            self._expiry_heap.compact_if_needed(
                len(self._challenges), lambda: ((e.expires_at, k) for k, e in self._challenges.items())
            )
        if record.account_id != account_id or record.security_epoch != security_epoch or record.expires_at <= current:
            return None
        return record


class MFALoginService:
    """Coordinate two-step MFA login challenges completed with TOTP or single-use recovery codes."""

    __slots__ = ("_clock", "_entropy", "_event_ids", "_events", "_methods", "_mfa", "_pepper", "_store", "_ttl")

    def __init__(
        self,
        store: MFALoginChallengeStore,
        mfa: MFAService,
        *,
        pepper: bytes | str,
        methods: frozenset[str] = MFA_LOGIN_METHODS,
        ttl: timedelta = timedelta(minutes=5),
        events: SecurityEventSink | None = None,
        clock: Callable[[], datetime] | None = None,
        entropy: Callable[[int], bytes] = secrets.token_bytes,
        event_ids: Callable[[], str] | None = None,
    ) -> None:
        """Initialize the MFA login challenge coordinator."""
        raw_pepper = pepper.encode("utf-8") if isinstance(pepper, str) else bytes(pepper)
        if len(raw_pepper) < _MINIMUM_PEPPER_BYTES:
            msg = f"MFALoginService.pepper must be at least {_MINIMUM_PEPPER_BYTES} bytes"
            raise ImproperConfigurationError(msg)
        if not methods or not methods.issubset(MFA_LOGIN_METHODS):
            msg = "MFALoginService.methods must be a non-empty subset of MFA_LOGIN_METHODS"
            raise ImproperConfigurationError(msg)
        if ttl <= timedelta(0) or ttl > _MAXIMUM_MFA_LOGIN_TTL:
            msg = "MFALoginService.ttl must be positive and at most 10 minutes"
            raise ImproperConfigurationError(msg)
        self._store = store
        self._mfa = mfa
        self._pepper = raw_pepper
        self._methods = frozenset(methods)
        self._ttl = ttl
        self._events: SecurityEventSink = events if events is not None else NoOpSecurityEventSink()
        self._clock: Callable[[], datetime] = clock or utc_now
        self._entropy = entropy
        self._event_ids: Callable[[], str] = event_ids or new_event_id

    async def create_challenge(
        self,
        account: LocalAccountState[Any],
        *,
        client_key: str | None = None,
        now: datetime | None = None,
    ) -> MFARequired | VerificationUnavailable:
        """Mint and store a short-lived MFA challenge after primary password authentication."""
        try:
            occurred_at = aware_utc(self._clock() if now is None else now)
            raw_token = self._entropy(_MFA_CHALLENGE_BYTES)
            if type(raw_token) is not bytes or len(raw_token) != _MFA_CHALLENGE_BYTES:
                return VerificationUnavailable()
            token = encode_b64url(raw_token)
            expires_at = occurred_at + self._ttl
            totp_methods = (
                await self._mfa.store.list_totp_methods(account.account_id) if "totp" in self._methods else ()
            )
            totp_method_ids = tuple(method.method_id for method in totp_methods)
            challenge = MFALoginChallenge(
                challenge_digest=_challenge_digest(self._pepper, token),
                account_id=account.account_id,
                security_epoch=account.security_epoch,
                client_key=client_key,
                issued_at=occurred_at,
                expires_at=expires_at,
            )
            await self._store.put(challenge)
        except Exception:
            _logger.exception("Failed to create MFA login challenge for account %r", account.account_id)
            return VerificationUnavailable()
        return MFARequired(
            challenge=token,
            account_id=account.account_id,
            expires_at=expires_at,
            methods=self._methods,
            totp_method_ids=totp_method_ids,
        )

    async def complete_challenge(
        self,
        challenge: str,
        *,
        account_id: str,
        security_epoch: int,
        method: str,
        code: str,
        method_id: str | None = None,
        client_key: str | None = None,
        now: datetime | None = None,
    ) -> AuthenticationEvidence | InvalidCredentials | VerificationUnavailable:
        """Consume a pending MFA challenge and verify TOTP or recovery code, returning MFA evidence."""
        if not challenge or not challenge.isascii() or method not in self._methods:
            return InvalidCredentials()
        try:
            occurred_at = aware_utc(self._clock() if now is None else now)
            record = await self._store.consume(
                _challenge_digest(self._pepper, challenge),
                account_id=account_id,
                security_epoch=security_epoch,
                now=occurred_at,
            )
        except Exception:
            _logger.exception("Failed to consume MFA login challenge for account %r", account_id)
            return VerificationUnavailable()
        if record is None or not _client_keys_match(record.client_key, client_key):
            return InvalidCredentials()
        if method == "totp":
            factor_result = await self._mfa.verify_totp(account_id, code, method_id=method_id, now=occurred_at)
        else:
            factor_result = await self._mfa.consume_recovery_code(account_id, code, now=occurred_at)
        if not isinstance(factor_result, AuthenticationEvidence):
            return factor_result
        await emit_auth_event(
            self._events,
            event_id=self._event_ids(),
            occurred_at=occurred_at,
            operation=LOGIN_MFA,
            outcome="authenticated",
            account_id=account_id,
            mechanism=method,
        )
        return AuthenticationEvidence(
            mechanism="mfa_login",
            slot="mfa",
            authenticated_at=occurred_at,
            methods=frozenset({"pwd", method}),
            traits=frozenset({AssuranceTrait.USER_VERIFIED}),
            amr=("pwd", "otp"),
        )


_MINIMUM_SECRET_BYTES = 20
_MAXIMUM_SECRET_BYTES = 64
_MAXIMUM_PERIOD_SECONDS = 300
_MAXIMUM_SKEW_STEPS = 10
_MAXIMUM_ENROLLMENT_TTL = timedelta(hours=1)
_MAXIMUM_MFA_LOGIN_TTL = timedelta(minutes=10)
_MINIMUM_PEPPER_BYTES = 32
_SHA256_DIGEST_BYTES = 32
_MAXIMUM_PEPPER_VERSION_LENGTH = 16
_RECOVERY_CODE_BYTES = 16
_MAXIMUM_RECOVERY_CODE_COUNT = 100
_MFA_CHALLENGE_BYTES = 32
_MAXIMUM_CONTEXT_TEXT = 512
_RECOVERY_CODE_DOMAIN = b"vertebra:recovery-code:v1\x00"
_MFA_CHALLENGE_DOMAIN = b"vertebra:mfa-login-challenge:v1\x00"
_TOTP_ALGORITHMS: dict[str, Callable[[], Any]] = {
    "sha1": hashlib.sha1,
    "sha256": hashlib.sha256,
    "sha512": hashlib.sha512,
}
_logger = logging.getLogger(__name__)


def _validate_totp_params(*, period: object, digits: object, error_cls: type[Exception] = ValueError) -> None:
    if type(period) is not int or not 1 <= period <= _MAXIMUM_PERIOD_SECONDS:
        raise error_cls(f"TOTP period must be an integer between 1 and {_MAXIMUM_PERIOD_SECONDS}")
    if type(digits) is not int or digits not in (6, 8):
        raise error_cls("TOTP digits must be 6 or 8")


def _new_identifier() -> str:
    return secrets.token_urlsafe(18)


def _is_strict_context_text(value: object) -> bool:
    return (
        type(value) is str
        and bool(value)
        and value == value.strip()
        and len(value) <= _MAXIMUM_CONTEXT_TEXT
        and all(ord(ch) >= ASCII_CONTROL_LIMIT for ch in value)
    )


def _resolve_totp_algorithm(algorithm: str) -> Callable[[], Any]:
    digest_fn = _TOTP_ALGORITHMS.get(algorithm.lower())
    if digest_fn is None:
        msg = f"Unsupported TOTP algorithm: {algorithm!r}"
        raise ValueError(msg)
    return digest_fn


def _decode_totp_secret(secret: str | bytes) -> bytes:
    if isinstance(secret, bytes):
        if len(secret) < _MINIMUM_SECRET_BYTES:
            msg = f"TOTP secret must be at least {_MINIMUM_SECRET_BYTES} bytes"
            raise ValueError(msg)
        return secret
    if type(secret) is not str or not secret.strip():
        msg = "TOTP secret must be non-empty Base32 text or bytes"
        raise ValueError(msg)
    normalized = secret.strip().replace(" ", "").upper()
    padded = normalized + "=" * (-len(normalized) % 8)
    try:
        decoded = base64.b32decode(padded, casefold=False)
    except (binascii.Error, ValueError) as exc:
        msg = "Invalid Base32 TOTP secret"
        raise ValueError(msg) from exc
    if len(decoded) < _MINIMUM_SECRET_BYTES:
        msg = f"TOTP secret must decode to at least {_MINIMUM_SECRET_BYTES} bytes"
        raise ValueError(msg)
    return decoded


def _resolve_timestamp(for_time: datetime | int | float | None) -> float:
    if for_time is None:
        return datetime.now(UTC).timestamp()
    if isinstance(for_time, datetime):
        return aware_utc(for_time).timestamp()
    if isinstance(for_time, bool):
        raise ValueError("TOTP for_time must be a timezone-aware datetime or numeric Unix timestamp")
    return float(for_time)


def _hotp_code(key_bytes: bytes, counter: int, *, digits: int, digest_fn: Callable[[], Any]) -> str:
    message = struct.pack(">Q", counter)
    digest = hmac.digest(key_bytes, message, digest_fn)
    offset = digest[-1] & 0x0F
    truncated = struct.unpack(">I", digest[offset : offset + 4])[0] & 0x7FFFFFFF
    return f"{truncated % (10**digits):0{digits}d}"


def _matched_totp_counter(secret: str, code: str, now: datetime, policy: TOTPPolicy) -> int | None:
    if type(code) is not str or len(code) != policy.digits or not code.isascii() or not code.isdigit():
        return None
    key_bytes = _decode_totp_secret(secret)
    digest_fn = _resolve_totp_algorithm(policy.algorithm)
    current_counter = int(now.timestamp()) // policy.period
    matched: int | None = None
    for offset in range(-policy.skew_steps, policy.skew_steps + 1):
        candidate_counter = current_counter + offset
        if candidate_counter < 0:
            continue
        expected = _hotp_code(key_bytes, candidate_counter, digits=policy.digits, digest_fn=digest_fn)
        if hmac.compare_digest(expected, code):
            matched = candidate_counter
    return matched


def _totp_aad(account_id: str, method_id: str, key_version: str) -> bytes:
    parts = (account_id, method_id, "totp", key_version)
    if any(not _is_strict_context_text(part) or "\x00" in part for part in parts):
        raise ValueError("Invalid TOTP associated data binding")
    return b"\x00".join(part.encode("utf-8") for part in parts)


def _mint_recovery_codes(key_version: str, count: int, entropy: Callable[[int], bytes]) -> tuple[str, ...]:
    codes: list[str] = []
    attempts = 0
    while len(codes) < count and attempts < count * 4:
        attempts += 1
        raw = entropy(_RECOVERY_CODE_BYTES)
        if type(raw) is not bytes or len(raw) != _RECOVERY_CODE_BYTES:
            msg = "Recovery code entropy source returned invalid bytes"
            raise ValueError(msg)
        code = f"rc_{key_version}_{raw.hex().upper()}"
        if code not in codes:
            codes.append(code)
    if len(codes) != count:
        msg = "Failed to generate distinct recovery codes"
        raise ValueError(msg)
    return tuple(codes)


def _parse_recovery_code_version(code: object) -> str:
    if type(code) is not str:
        raise TypeError("Recovery code must be text")
    parts = code.split("_")
    if (
        len(parts) != 3
        or parts[0] != "rc"
        or not _is_strict_context_text(parts[1])
        or len(parts[2]) != _RECOVERY_CODE_BYTES * 2
        or parts[2] != parts[2].upper()
        or any(ch not in "0123456789ABCDEF" for ch in parts[2])
    ):
        msg = "Malformed recovery code"
        raise ValueError(msg)
    return parts[1]


def _recovery_code_digest(pepper: RecoveryCodePepper, account_id: str, code: str) -> bytes:
    _parse_recovery_code_version(code)
    if not _is_strict_context_text(account_id) or "\x00" in account_id:
        msg = "Invalid account_id for recovery code digest"
        raise ValueError(msg)
    payload = _RECOVERY_CODE_DOMAIN + account_id.encode("utf-8") + b"\x00" + code.encode("ascii")
    return hmac.digest(pepper.key, payload, hashlib.sha256)


def _challenge_digest(pepper: bytes, challenge: str) -> bytes:
    return hmac.digest(pepper, _MFA_CHALLENGE_DOMAIN + challenge.encode("ascii"), hashlib.sha256)


def _client_keys_match(expected: str | None, actual: str | None) -> bool:
    if expected is None or actual is None:
        return expected is None and actual is None
    return hmac.compare_digest(expected.encode("utf-8"), actual.encode("utf-8"))
