"""Canonical local-account rate-limit operation constants, policies, and dual-bucket guard."""

import asyncio
import hashlib
import hmac
import logging
import math
import threading
import uuid
import weakref
from collections.abc import AsyncGenerator, Callable, Iterable, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Protocol, runtime_checkable

import msgspec

from vertebra.framework.security.events import (
    NoOpSecurityEventSink,
    SecurityEvent,
    SecurityEventSink,
    emit_security_event,
)
from vertebra.framework.security.policy import VerificationUnavailable
from vertebra.framework.security.revocation import _aware_utc, _is_strict_text, _utc_now
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.validation import FrozenDict

if TYPE_CHECKING:
    from vertebra.framework.stores import KeyValueStoreProtocol

__all__ = (
    "DEFAULT_RATE_LIMIT_POLICIES",
    "LOGIN",
    "LOGIN_MFA",
    "MFA_RECOVERY_CONSUME",
    "MFA_RECOVERY_REPLACE",
    "MFA_TOTP_ENROLL",
    "MFA_TOTP_REMOVE",
    "MFA_TOTP_VERIFY",
    "PASSKEY_ASSERT",
    "PASSKEY_AUTH_OPTIONS",
    "PASSKEY_REGISTER_OPTIONS",
    "PASSKEY_REGISTER_VERIFY",
    "PASSKEY_REMOVE",
    "PASSWORD_RESET",
    "PASSWORD_VERIFY",
    "RATE_LIMITED_OPERATIONS",
    "RECOVERY",
    "REFRESH_ROTATE",
    "REGISTRATION",
    "VERIFICATION_CONSUME",
    "VERIFICATION_RESEND",
    "FixedWindowOperationRateLimiter",
    "OperationRateLimitGuard",
    "OperationRateLimiter",
    "RateLimitAttempt",
    "RateLimitDecision",
    "RateLimitPolicy",
    "RateLimitUnavailable",
    "RateLimited",
    "UnlimitedRateLimiter",
)

LOGIN = "local.login"
LOGIN_MFA = "local.login.mfa"
REGISTRATION = "local.registration"
RECOVERY = "local.recovery"
PASSWORD_RESET = "local.password.reset"
PASSWORD_VERIFY = "local.password.verify"
VERIFICATION_RESEND = "local.verification.resend"
VERIFICATION_CONSUME = "local.verification.consume"
REFRESH_ROTATE = "local.refresh.rotate"
MFA_TOTP_ENROLL = "local.mfa.totp.enroll"
MFA_TOTP_VERIFY = "local.mfa.totp.verify"
MFA_TOTP_REMOVE = "local.mfa.totp.remove"
MFA_RECOVERY_CONSUME = "local.mfa.recovery.consume"
MFA_RECOVERY_REPLACE = "local.mfa.recovery.replace"
PASSKEY_REGISTER_OPTIONS = "local.passkey.registration.options"
PASSKEY_REGISTER_VERIFY = "local.passkey.registration.verify"
PASSKEY_AUTH_OPTIONS = "local.passkey.authentication.options"
PASSKEY_ASSERT = "local.passkey.assert"
PASSKEY_REMOVE = "local.passkey.remove"

RATE_LIMITED_OPERATIONS: frozenset[str] = frozenset(
    {
        LOGIN,
        LOGIN_MFA,
        REGISTRATION,
        RECOVERY,
        PASSWORD_RESET,
        PASSWORD_VERIFY,
        VERIFICATION_RESEND,
        VERIFICATION_CONSUME,
        REFRESH_ROTATE,
        MFA_TOTP_ENROLL,
        MFA_TOTP_VERIFY,
        MFA_TOTP_REMOVE,
        MFA_RECOVERY_CONSUME,
        MFA_RECOVERY_REPLACE,
        PASSKEY_REGISTER_OPTIONS,
        PASSKEY_REGISTER_VERIFY,
        PASSKEY_AUTH_OPTIONS,
        PASSKEY_ASSERT,
        PASSKEY_REMOVE,
    }
)


class RateLimitPolicy(msgspec.Struct, frozen=True, gc=False):
    """Per-operation fixed-window rate-limit budget applied independently to each bucket."""

    limit: int
    window: timedelta

    def __post_init__(self) -> None:
        """Require a bounded positive integer limit and whole-second window up to one day."""
        max_limit = 1_000_000
        max_window = timedelta(days=1)
        if type(self.limit) is not int or not 1 <= self.limit <= max_limit:
            msg = f"RateLimitPolicy.limit must be an integer between 1 and {max_limit}"
            raise ImproperConfigurationError(msg)
        if self.window <= timedelta(0) or self.window > max_window or self.window.microseconds != 0:
            msg = "RateLimitPolicy.window must be positive whole seconds of at most one day"
            raise ImproperConfigurationError(msg)


DEFAULT_RATE_LIMIT_POLICIES: Mapping[str, RateLimitPolicy] = FrozenDict(
    {
        LOGIN: RateLimitPolicy(limit=10, window=timedelta(minutes=5)),
        LOGIN_MFA: RateLimitPolicy(limit=10, window=timedelta(minutes=5)),
        MFA_RECOVERY_CONSUME: RateLimitPolicy(limit=10, window=timedelta(minutes=5)),
        MFA_RECOVERY_REPLACE: RateLimitPolicy(limit=5, window=timedelta(hours=1)),
        MFA_TOTP_ENROLL: RateLimitPolicy(limit=5, window=timedelta(hours=1)),
        MFA_TOTP_REMOVE: RateLimitPolicy(limit=5, window=timedelta(hours=1)),
        MFA_TOTP_VERIFY: RateLimitPolicy(limit=10, window=timedelta(minutes=5)),
        PASSKEY_ASSERT: RateLimitPolicy(limit=20, window=timedelta(minutes=5)),
        PASSKEY_AUTH_OPTIONS: RateLimitPolicy(limit=20, window=timedelta(minutes=5)),
        PASSKEY_REGISTER_OPTIONS: RateLimitPolicy(limit=5, window=timedelta(hours=1)),
        PASSKEY_REGISTER_VERIFY: RateLimitPolicy(limit=10, window=timedelta(minutes=5)),
        PASSKEY_REMOVE: RateLimitPolicy(limit=5, window=timedelta(hours=1)),
        REGISTRATION: RateLimitPolicy(limit=5, window=timedelta(hours=1)),
        RECOVERY: RateLimitPolicy(limit=5, window=timedelta(hours=1)),
        PASSWORD_RESET: RateLimitPolicy(limit=10, window=timedelta(hours=1)),
        PASSWORD_VERIFY: RateLimitPolicy(limit=10, window=timedelta(minutes=5)),
        VERIFICATION_RESEND: RateLimitPolicy(limit=5, window=timedelta(hours=1)),
        VERIFICATION_CONSUME: RateLimitPolicy(limit=10, window=timedelta(minutes=5)),
        REFRESH_ROTATE: RateLimitPolicy(limit=60, window=timedelta(minutes=5)),
    }
)


class RateLimitAttempt(msgspec.Struct, frozen=True, gc=False):
    """Single bucketed rate-limit attempt submitted to an ``OperationRateLimiter``."""

    operation: str
    client_key: str | None = None
    subject_digest: str | None = None
    cost: int = 1

    def __post_init__(self) -> None:
        """Validate operation name, bounded non-empty bucket keys, and positive cost."""
        if not _is_strict_text(self.operation):
            msg = "RateLimitAttempt.operation must be non-empty text without control characters"
            raise ValueError(msg)
        for key_value in (self.client_key, self.subject_digest):
            if key_value is not None and (not _is_strict_text(key_value) or len(key_value) > _MAXIMUM_KEY_TEXT):
                msg = (
                    f"RateLimitAttempt bucket keys must be non-empty strings of at most "
                    f"{_MAXIMUM_KEY_TEXT} chars without control characters"
                )
                raise ValueError(msg)
        if type(self.cost) is not int or not 1 <= self.cost <= _MAXIMUM_COST:
            msg = f"RateLimitAttempt.cost must be an integer between 1 and {_MAXIMUM_COST}"
            raise ValueError(msg)


class RateLimitDecision(msgspec.Struct, frozen=True, gc=False):
    """Verdict returned by an ``OperationRateLimiter`` for one attempt."""

    allowed: bool
    retry_after: int | None = None

    def __post_init__(self) -> None:
        """Require boolean ``allowed`` and positive whole-second ``retry_after`` only on denial."""
        if self.retry_after is not None and (type(self.retry_after) is not int or self.retry_after < 1):
            msg = "RateLimitDecision.retry_after must be a positive whole number of seconds"
            raise ValueError(msg)
        if self.allowed and self.retry_after is not None:
            msg = "Allowed RateLimitDecision cannot carry retry_after"
            raise ValueError(msg)


class RateLimited(msgspec.Struct, frozen=True, gc=False):
    """Sanitized denial outcome returned when an operation budget is exhausted."""

    retry_after: int | None = None
    code: str = "rate_limited"


class RateLimitUnavailable(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Fail-closed outcome returned when a rate-limit store or backend errors."""

    code: str = "verification_unavailable"
    retry_after: int | None = None


@runtime_checkable
class OperationRateLimiter(Protocol):
    """Protocol for operation-scoped rate limiters evaluated by ``OperationRateLimitGuard``."""

    async def acquire(self, request: RateLimitAttempt) -> RateLimitDecision:
        """Consume ``request.cost`` from each present bucket and return the decision."""
        ...


class UnlimitedRateLimiter:
    """No-op rate limiter allowing every attempt when rate limiting is delegated to the edge."""

    __slots__ = ()

    async def acquire(self, request: RateLimitAttempt) -> RateLimitDecision:
        """Allow ``request`` without consuming any budget."""
        _ = request
        return RateLimitDecision(allowed=True)


class FixedWindowOperationRateLimiter:
    """Fixed-window dual-bucket operation rate limiter backed by any ``KeyValueStoreProtocol``."""

    __slots__ = ("_clock", "_key_prefix", "_locks", "_policies", "_store")

    def __init__(
        self,
        store: "KeyValueStoreProtocol | None" = None,
        *,
        policies: Mapping[str, RateLimitPolicy] = DEFAULT_RATE_LIMIT_POLICIES,
        key_prefix: str = "vertebra:op_rate_limit",
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        """Initialize a fixed-window operation limiter over ``store`` (defaulting to ``MemoryStore``).

        Args:
            store: Async key-value store; creates a dedicated ``MemoryStore`` when omitted.
            policies: Mapping of operation names to ``RateLimitPolicy`` budgets.
            key_prefix: Keyspace prefix for fixed-window counter entries.
            clock: Callable returning timezone-aware UTC ``datetime``.

        Raises:
            ImproperConfigurationError: When configuration arguments fail validation.
        """
        if not _is_strict_text(key_prefix):
            msg = "FixedWindowOperationRateLimiter.key_prefix must be non-empty without control characters"
            raise ImproperConfigurationError(msg)
        validated_policies: dict[str, RateLimitPolicy] = {}
        for name, policy in policies.items():
            if not _is_strict_text(name):
                msg = "Rate limit policy operation names must be non-empty without control characters"
                raise ImproperConfigurationError(msg)
            validated_policies[name] = policy
        self._store: KeyValueStoreProtocol = (
            store if store is not None else ensure_module("vertebra.framework.stores").MemoryStore()
        )
        self._policies: FrozenDict[str, RateLimitPolicy] = FrozenDict(validated_policies)
        self._key_prefix = key_prefix.strip(":")
        self._clock: Callable[[], datetime] = clock or _utc_now
        self._locks = _KeyedAsyncLocks()

    @property
    def policies(self) -> Mapping[str, RateLimitPolicy]:
        """Immutable mapping of configured operation policies."""
        return self._policies

    async def acquire(self, request: RateLimitAttempt) -> RateLimitDecision:
        """Charge both client and subject buckets independently for ``request.operation``.

        Args:
            request: Operation name, optional client key and subject digest, and cost.

        Returns:
            ``RateLimitDecision(allowed=True)`` when within budget, or denied with the longest ``retry_after``.

        Raises:
            RuntimeError: When a stored counter cannot be parsed as an integer.
        """
        policy = self._policies.get(request.operation)
        if policy is None:
            return RateLimitDecision(allowed=True)
        buckets = [
            (kind, val) for kind, val in (("c", request.client_key), ("s", request.subject_digest)) if val is not None
        ]
        if not buckets:
            return RateLimitDecision(allowed=True)
        lock_keys = [f"{request.operation}\x00{kind}\x00{val}" for kind, val in buckets]
        async with self._locks.lock_many(lock_keys):
            now = _aware_utc(self._clock())
            retry_after = 0
            for kind, bucket_value in buckets:
                exhausted = await self._consume_bucket(request, policy, kind=kind, value=bucket_value, now=now)
                if exhausted is not None:
                    retry_after = max(retry_after, exhausted)
            if retry_after > 0:
                return RateLimitDecision(allowed=False, retry_after=retry_after)
            return RateLimitDecision(allowed=True)

    async def _consume_bucket(
        self,
        request: RateLimitAttempt,
        policy: RateLimitPolicy,
        *,
        kind: str,
        value: str,
        now: datetime,
    ) -> int | None:
        """Increment one fixed-window bucket and return ``retry_after`` seconds if exhausted."""
        window_secs = int(policy.window.total_seconds())
        elapsed = now.timestamp()
        slot = int(elapsed // window_secs)
        bucket_hash = hashlib.sha256(f"{request.operation}\x00{kind}\x00{value}".encode()).hexdigest()
        storage_key = f"{self._key_prefix}:{slot}:{bucket_hash}"
        raw = await self._store.get(storage_key)
        try:
            used = int(raw) if raw is not None else 0
        except ValueError as exc:
            msg = "Rate limit counter is unreadable"
            raise RuntimeError(msg) from exc
        used += request.cost
        await self._store.set(storage_key, str(used).encode("ascii"), expires_in=window_secs)
        if used <= policy.limit:
            return None
        return max(1, math.ceil((slot + 1) * window_secs - elapsed))


class OperationRateLimitGuard:
    """Dual-bucket operation rate-limit guard using HMAC-SHA256 peppered subject digests and fail-closed errors."""

    __slots__ = ("_clock", "_event_ids", "_events", "_limiter", "_pepper")

    def __init__(
        self,
        limiter: OperationRateLimiter,
        *,
        pepper: bytes,
        events: SecurityEventSink | None = None,
        clock: Callable[[], datetime] | None = None,
        event_ids: Callable[[], str] | None = None,
    ) -> None:
        """Initialize the operation rate-limit guard.

        Args:
            limiter: Underlying ``OperationRateLimiter`` enforcing budgets.
            pepper: Secret bytes (>= 32 bytes) used to compute HMAC-SHA256 subject bucket digests.
            events: Optional ``SecurityEventSink`` notified when an attempt is denied.
            clock: Callable returning timezone-aware UTC ``datetime``.
            event_ids: Callable generating unique event IDs for denial audit events.

        Raises:
            ImproperConfigurationError: When ``limiter``, ``pepper``, ``events``, ``clock``, or ``event_ids`` is invalid.
        """
        raw_pepper: object = pepper
        if type(raw_pepper) is not bytes or len(pepper) < _MINIMUM_PEPPER_BYTES:
            msg = f"OperationRateLimitGuard.pepper must be bytes of at least {_MINIMUM_PEPPER_BYTES} bytes"
            raise ImproperConfigurationError(msg)
        self._limiter = limiter
        self._pepper = pepper
        self._events: SecurityEventSink = events if events is not None else NoOpSecurityEventSink()
        self._clock: Callable[[], datetime] = clock or _utc_now
        self._event_ids: Callable[[], str] = event_ids or _new_event_id

    @property
    def limiter(self) -> OperationRateLimiter:
        """Configured ``OperationRateLimiter`` instance."""
        return self._limiter

    def subject_digest(self, identifier: str) -> str:
        """Derive a stable HMAC-SHA256 hex bucket digest for ``identifier`` without exposing raw PII.

        Args:
            identifier: Normalized account identifier to hash into the subject bucket.

        Returns:
            Lowercase 64-character hex digest.

        Raises:
            ValueError: When ``identifier`` is blank.
        """
        if not _is_strict_text(identifier):
            msg = "Rate limit identifier must be non-empty text without control characters"
            raise ValueError(msg)
        payload = _SUBJECT_DIGEST_LABEL + identifier.encode("utf-8")
        return hmac.digest(self._pepper, payload, hashlib.sha256).hex()

    async def check(
        self,
        operation: str,
        *,
        client_key: str | None = None,
        identifier: str | None = None,
        cost: int = 1,
    ) -> RateLimited | RateLimitUnavailable | None:
        """Evaluate client and subject buckets, failing closed on limiter outages.

        Args:
            operation: Canonical operation key (for example ``LOGIN``).
            client_key: Trusted client identity for the client bucket, or ``None`` to skip.
            identifier: Normalized subject identifier digested before reaching the limiter, or ``None``.
            cost: Positive integer cost charged against each active bucket.

        Returns:
            ``None`` when permitted, ``RateLimited`` when exhausted, or ``RateLimitUnavailable`` on backend error.
        """
        try:
            attempt = RateLimitAttempt(
                operation=operation,
                client_key=client_key,
                subject_digest=self.subject_digest(identifier) if identifier is not None else None,
                cost=cost,
            )
            decision = await self._limiter.acquire(attempt)
        except Exception:
            _logger.exception("Rate limiter unavailable for operation %r", operation)
            return RateLimitUnavailable()
        if decision.allowed:
            return None
        await self._emit_denial(operation)
        return RateLimited(retry_after=decision.retry_after)

    def __repr__(self) -> str:
        """Return a redacted representation omitting the HMAC pepper."""
        return f"OperationRateLimitGuard(limiter={type(self._limiter).__name__}, pepper=<redacted>)"

    async def _emit_denial(self, operation: str) -> None:
        """Emit a secret-free rate-limit denial audit event without altering the denial verdict."""
        try:
            event = SecurityEvent(
                event_id=self._event_ids(),
                occurred_at=_aware_utc(self._clock()),
                operation=operation,
                outcome=_OUTCOME_RATE_LIMITED,
            )
        except Exception:
            _logger.exception("Failed to build rate-limit denial event for operation %r", operation)
            return
        await emit_security_event(self._events, event)


_MINIMUM_PEPPER_BYTES = 32
_MAXIMUM_COST = 1_000
_MAXIMUM_KEY_TEXT = 512
_OUTCOME_RATE_LIMITED = "rate_limited"
_SUBJECT_DIGEST_LABEL = b"vertebra:rate-limit:subject\x00"
_logger = logging.getLogger(__name__)


def _new_event_id() -> str:
    """Return a fresh opaque hex event identifier."""
    return uuid.uuid4().hex


class _AsyncLockEntry:
    """Reference-counted ``asyncio.Lock`` entry scoped to one event loop and key."""

    __slots__ = ("lock", "waiters")

    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.waiters = 0


async def _check_rate_limit(
    guard: OperationRateLimitGuard | None,
    operation: str,
    *,
    client_key: str | None,
    identifier: str | None,
) -> RateLimited | VerificationUnavailable | None:
    """Evaluate ``guard`` for ``operation``, translating backend outages into ``VerificationUnavailable``."""
    if guard is None:
        return None
    decision = await guard.check(operation, client_key=client_key, identifier=identifier)
    if isinstance(decision, RateLimitUnavailable):
        return VerificationUnavailable(retry_after=decision.retry_after)
    return decision


class _KeyedAsyncLocks:
    """Loop-safe reference-counted per-key async lock pool with canonical multi-key ordering."""

    __slots__ = ("_guard", "_loops")

    def __init__(self) -> None:
        self._guard = threading.Lock()
        self._loops: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[str, _AsyncLockEntry]] = (
            weakref.WeakKeyDictionary()
        )

    @asynccontextmanager
    async def lock(self, key: str) -> AsyncGenerator[None]:
        """Acquire the per-loop async lock for ``key`` and release it on exit."""
        loop = asyncio.get_running_loop()
        with self._guard:
            table = self._loops.get(loop)
            if table is None:
                table = {}
                self._loops[loop] = table
            entry = table.get(key)
            if entry is None:
                entry = _AsyncLockEntry()
                table[key] = entry
            entry.waiters += 1
        try:
            async with entry.lock:
                yield
        finally:
            with self._guard:
                entry.waiters -= 1
                if entry.waiters == 0 and table.get(key) is entry:
                    table.pop(key, None)

    @asynccontextmanager
    async def lock_many(self, keys: Iterable[str]) -> AsyncGenerator[None]:
        """Acquire per-loop async locks for all ``keys`` in sorted canonical order."""
        ordered = sorted(set(keys))
        if not ordered:
            yield
            return
        if len(ordered) == 1:
            async with self.lock(ordered[0]):
                yield
            return
        async with AsyncExitStack() as stack:
            for key in ordered:
                await stack.enter_async_context(self.lock(key))
            yield

    def active_entries(self) -> dict[tuple[int, str], _AsyncLockEntry]:
        """Return a snapshot of active per-loop lock entries across live event loops."""
        with self._guard:
            return {(id(loop), key): entry for loop, table in self._loops.items() for key, entry in table.items()}
