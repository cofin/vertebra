"""Registration, verification, recovery, and password changes."""

import hmac
import inspect
import logging
import uuid
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta
from typing import Any, cast

from vertebra.framework.auth._common import MAX_SECURITY_EPOCH, aware_utc, is_strict_text, utc_now, valid_security_epoch
from vertebra.framework.auth.accounts.models import (
    DEFAULT_REAUTHENTICATION_TTL,
    DEFAULT_TOKEN_ATTEMPTS,
    InvalidInvitation,
    LifecycleAccepted,
    LifecycleRejected,
    PasswordChangeOutcome,
    PasswordChangeStatus,
    PasswordHasher,
    PasswordPolicy,
    PasswordPolicyDecision,
    PasswordReauthenticationProof,
    PasswordResetOutcome,
    PasswordResetStatus,
    RegistrationMode,
    RegistrationStatus,
    TokenPurpose,
    VerificationOutcome,
    VerificationStatus,
    normalize_identifier,
)
from vertebra.framework.auth.accounts.stores import (
    AccountLookup,
    PasswordCredentialStore,
    RecoveryTokenStore,
    RegistrationStore,
    VerificationTokenStore,
)
from vertebra.framework.auth.accounts.tokens import (
    NotificationCommand,
    PurposeTokenCodec,
    PurposeTokenProof,
    _approved_return_url,
)
from vertebra.framework.security.events import (
    NoOpSecurityEventSink,
    SecurityEvent,
    SecurityEventSink,
    emit_security_event,
)
from vertebra.framework.security.operations import (
    PASSWORD_RESET,
    RECOVERY,
    REGISTRATION,
    VERIFICATION_CONSUME,
    VERIFICATION_RESEND,
    OperationRateLimitGuard,
    RateLimited,
    RateLimitUnavailable,
)
from vertebra.framework.security.policy import InvalidCredentials, VerificationUnavailable
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import run_sync

__all__ = ("PasswordChangeService", "RecoveryTokenService", "RegistrationService", "VerificationTokenService")


class RegistrationService:
    """Orchestrate enumeration-resistant self-service account registration."""

    __slots__ = (
        "_clock",
        "_event_ids",
        "_events",
        "_hasher",
        "_mode",
        "_normalizer",
        "_on_notification",
        "_password_policy",
        "_rate_limits",
        "_require_verification",
        "_store",
        "_tokens",
        "_verification_attempts",
        "_verification_lifetime",
        "_verification_return_url",
    )

    def __init__(
        self,
        store: RegistrationStore,
        hasher: PasswordHasher,
        tokens: PurposeTokenCodec,
        *,
        mode: RegistrationMode = RegistrationMode.OPEN,
        require_verification: bool = True,
        password_policy: PasswordPolicy | None = None,
        verification_lifetime: timedelta = timedelta(hours=24),
        verification_attempts: int = DEFAULT_TOKEN_ATTEMPTS,
        verification_return_url: str | None = None,
        events: SecurityEventSink | None = None,
        rate_limits: OperationRateLimitGuard | None = None,
        on_notification: Callable[[NotificationCommand], Awaitable[None]] | None = None,
        clock: Callable[[], datetime] | None = None,
        normalizer: Callable[[str], str] = normalize_identifier,
        event_ids: Callable[[], str] | None = None,
    ) -> None:
        """Initialize the registration service with policy, hasher, token codec, and optional hooks."""
        if type(mode) is not RegistrationMode:
            msg = "RegistrationService.mode must be a RegistrationMode"
            raise ImproperConfigurationError(msg)
        if verification_lifetime <= timedelta(0):
            msg = "RegistrationService.verification_lifetime must be positive"
            raise ImproperConfigurationError(msg)
        if verification_return_url is not None and not _approved_return_url(verification_return_url):
            msg = "RegistrationService.verification_return_url must be an approved HTTP(S) URL"
            raise ImproperConfigurationError(msg)
        self._store = store
        self._hasher = hasher
        self._tokens = tokens
        self._mode = mode
        self._require_verification = bool(require_verification)
        self._password_policy = password_policy if password_policy is not None else PasswordPolicy()
        self._verification_lifetime = verification_lifetime
        self._verification_attempts = verification_attempts
        self._verification_return_url = verification_return_url
        self._events: SecurityEventSink = events if events is not None else NoOpSecurityEventSink()
        self._rate_limits = rate_limits
        self._on_notification = on_notification
        self._clock: Callable[[], datetime] = clock or utc_now
        self._normalizer = normalizer
        self._event_ids: Callable[[], str] = event_ids or _new_event_id

    @property
    def mode(self) -> RegistrationMode:
        """Configured registration policy mode."""
        return self._mode

    async def register(
        self,
        identifier: str,
        password: str,
        *,
        display_name: str | None = None,
        invitation_token: str | None = None,
        now: datetime | None = None,
        client_key: str | None = None,
    ) -> (
        LifecycleAccepted
        | InvalidInvitation
        | LifecycleRejected
        | PasswordPolicyDecision
        | RateLimited
        | VerificationUnavailable
    ):
        """Register an account with constant-shape enumeration-resistant outcomes."""
        try:
            occurred_at = aware_utc(self._clock() if now is None else now)
        except (AttributeError, TypeError, ValueError):
            return LifecycleRejected()
        if self._mode is RegistrationMode.CLOSED:
            await emit_security_event(
                self._events,
                SecurityEvent(
                    event_id=self._event_ids(),
                    occurred_at=occurred_at,
                    operation=REGISTRATION,
                    outcome="closed",
                ),
            )
            return LifecycleRejected(detail="Registration is closed.")
        try:
            normalized = self._normalizer(identifier)
        except (TypeError, UnicodeError, ValueError):
            return LifecycleRejected()
        if not is_strict_text(normalized):
            return LifecycleRejected()
        limited = await _check_rate_limit(self._rate_limits, REGISTRATION, client_key=client_key, identifier=normalized)
        if limited is not None:
            return limited
        try:
            policy_decision = self._password_policy.check(password, normalized_identifier=normalized)
        except Exception:
            _logger.exception("Password policy check failed during registration")
            return VerificationUnavailable()
        if not policy_decision.accepted:
            return policy_decision
        invitation_proof: PurposeTokenProof | None = None
        if self._mode is RegistrationMode.INVITATION_ONLY:
            invitation_proof = self._tokens.proof(invitation_token, expected_purpose=TokenPurpose.INVITATION)
            if invitation_proof is None:
                return InvalidInvitation()
        try:
            password_hash = await _hash_password(self._hasher, password)
            verification = (
                self._tokens.issue(
                    TokenPurpose.VERIFICATION,
                    now=occurred_at,
                    lifetime=self._verification_lifetime,
                    template="local.verify",
                    destination=normalized,
                    return_url=self._verification_return_url,
                    maximum_attempts=self._verification_attempts,
                )
                if self._require_verification
                else None
            )
            event = SecurityEvent(
                event_id=self._event_ids(),
                occurred_at=occurred_at,
                operation=REGISTRATION,
                outcome="created",
                mechanism="password",
            )
            outcome = await self._store.register(
                normalized_identifier=normalized,
                password_hash=password_hash,
                display_name=display_name,
                invitation_proof=invitation_proof,
                verification=verification,
                verified=not self._require_verification,
                now=occurred_at,
                event=event,
            )
        except Exception:
            _logger.exception("Registration failed for normalized identifier")
            return VerificationUnavailable()
        if outcome.status is RegistrationStatus.INVALID_INVITATION:
            await emit_security_event(
                self._events,
                SecurityEvent(
                    event_id=self._event_ids(),
                    occurred_at=occurred_at,
                    operation=REGISTRATION,
                    outcome="invalid_invitation",
                    mechanism="password",
                ),
            )
            return InvalidInvitation()
        if outcome.status is RegistrationStatus.CLOSED:
            return LifecycleRejected(detail="Registration is closed.")
        account_id = outcome.account.account_id if outcome.account is not None else None
        await emit_security_event(
            self._events,
            SecurityEvent(
                event_id=self._event_ids(),
                occurred_at=occurred_at,
                operation=REGISTRATION,
                outcome=outcome.status.value,
                account_id=account_id,
                mechanism="password",
            ),
        )
        if (
            outcome.status is RegistrationStatus.CREATED
            and verification is not None
            and self._on_notification is not None
        ):
            await _dispatch_notification(self._on_notification, verification.notification)
        return LifecycleAccepted()


class VerificationTokenService:
    """Issue enumeration-resistant verification resends and consume verification tokens."""

    __slots__ = (
        "_accounts",
        "_clock",
        "_event_ids",
        "_events",
        "_lifetime",
        "_maximum_attempts",
        "_normalizer",
        "_on_notification",
        "_rate_limits",
        "_return_url",
        "_store",
        "_tokens",
    )

    def __init__(
        self,
        accounts: AccountLookup,
        store: VerificationTokenStore,
        tokens: PurposeTokenCodec,
        *,
        lifetime: timedelta = timedelta(hours=24),
        maximum_attempts: int = DEFAULT_TOKEN_ATTEMPTS,
        return_url: str | None = None,
        events: SecurityEventSink | None = None,
        rate_limits: OperationRateLimitGuard | None = None,
        on_notification: Callable[[NotificationCommand], Awaitable[None]] | None = None,
        clock: Callable[[], datetime] | None = None,
        normalizer: Callable[[str], str] = normalize_identifier,
        event_ids: Callable[[], str] | None = None,
    ) -> None:
        """Initialize the verification token lifecycle service."""
        if lifetime <= timedelta(0):
            msg = "VerificationTokenService.lifetime must be positive"
            raise ImproperConfigurationError(msg)
        if return_url is not None and not _approved_return_url(return_url):
            msg = "VerificationTokenService.return_url must be an approved HTTP(S) URL"
            raise ImproperConfigurationError(msg)
        self._accounts = accounts
        self._store = store
        self._tokens = tokens
        self._lifetime = lifetime
        self._maximum_attempts = maximum_attempts
        self._return_url = return_url
        self._events: SecurityEventSink = events if events is not None else NoOpSecurityEventSink()
        self._rate_limits = rate_limits
        self._on_notification = on_notification
        self._clock: Callable[[], datetime] = clock or utc_now
        self._normalizer = normalizer
        self._event_ids: Callable[[], str] = event_ids or _new_event_id

    async def resend(
        self,
        identifier: str,
        *,
        now: datetime | None = None,
        client_key: str | None = None,
    ) -> LifecycleAccepted | RateLimited | VerificationUnavailable:
        """Re-issue a verification token for eligible accounts while returning an identical response to all callers."""
        try:
            occurred_at = aware_utc(self._clock() if now is None else now)
            normalized = self._normalizer(identifier)
        except (TypeError, UnicodeError, ValueError):
            return LifecycleAccepted()
        if not is_strict_text(normalized):
            return LifecycleAccepted()
        limited = await _check_rate_limit(
            self._rate_limits, VERIFICATION_RESEND, client_key=client_key, identifier=normalized
        )
        if limited is not None:
            return limited
        try:
            delivery = self._tokens.issue(
                TokenPurpose.VERIFICATION,
                now=occurred_at,
                lifetime=self._lifetime,
                template="local.verify",
                destination=normalized,
                return_url=self._return_url,
                maximum_attempts=self._maximum_attempts,
            )
            account = await self._accounts.find_for_login(normalized)
            if account is not None and account.active and not account.verified:
                issue, notification = delivery.bind(account.account_id)
                event = SecurityEvent(
                    event_id=self._event_ids(),
                    occurred_at=occurred_at,
                    operation=VERIFICATION_RESEND,
                    outcome="issued",
                    account_id=account.account_id,
                    mechanism="password",
                )
                await self._store.issue_verification_token(
                    issue,
                    notification=notification,
                    event=event,
                    now=occurred_at,
                )
                await emit_security_event(self._events, event)
                if self._on_notification is not None:
                    await _dispatch_notification(self._on_notification, notification)
        except Exception:
            _logger.exception("Verification resend failed")
            return VerificationUnavailable()
        return LifecycleAccepted()

    async def confirm(
        self,
        token: str,
        *,
        now: datetime | None = None,
        client_key: str | None = None,
    ) -> VerificationOutcome | RateLimited | VerificationUnavailable:
        """Consume a verification token and mark its bound account verified."""
        try:
            occurred_at = aware_utc(self._clock() if now is None else now)
        except (AttributeError, TypeError, ValueError):
            return VerificationOutcome(VerificationStatus.INVALID)
        limited = await _check_rate_limit(
            self._rate_limits, VERIFICATION_CONSUME, client_key=client_key, identifier=None
        )
        if limited is not None:
            return limited
        proof = self._tokens.proof(token, expected_purpose=TokenPurpose.VERIFICATION)
        if proof is None:
            return VerificationOutcome(VerificationStatus.INVALID)
        try:
            event = SecurityEvent(
                event_id=self._event_ids(),
                occurred_at=occurred_at,
                operation=VERIFICATION_CONSUME,
                outcome="verified",
                mechanism="password",
            )
            outcome = await self._store.consume_verification_token(proof, now=occurred_at, event=event)
        except Exception:
            _logger.exception("Verification confirmation failed")
            return VerificationUnavailable()
        await emit_security_event(
            self._events,
            SecurityEvent(
                event_id=self._event_ids(),
                occurred_at=occurred_at,
                operation=VERIFICATION_CONSUME,
                outcome=outcome.status.value,
                account_id=outcome.account_id,
                mechanism="password",
            ),
        )
        return outcome


class RecoveryTokenService:
    """Issue enumeration-resistant recovery tokens and execute atomic epoch-bumping password resets."""

    __slots__ = (
        "_accounts",
        "_clock",
        "_event_ids",
        "_events",
        "_hasher",
        "_lifetime",
        "_maximum_attempts",
        "_normalizer",
        "_on_notification",
        "_on_sessions_revoked",
        "_password_policy",
        "_rate_limits",
        "_return_url",
        "_store",
        "_tokens",
    )

    def __init__(
        self,
        accounts: AccountLookup,
        store: RecoveryTokenStore,
        hasher: PasswordHasher,
        tokens: PurposeTokenCodec,
        *,
        password_policy: PasswordPolicy | None = None,
        lifetime: timedelta = timedelta(minutes=30),
        maximum_attempts: int = DEFAULT_TOKEN_ATTEMPTS,
        return_url: str | None = None,
        events: SecurityEventSink | None = None,
        rate_limits: OperationRateLimitGuard | None = None,
        on_notification: Callable[[NotificationCommand], Awaitable[None]] | None = None,
        on_sessions_revoked: Callable[[str, int], Awaitable[None]] | None = None,
        clock: Callable[[], datetime] | None = None,
        normalizer: Callable[[str], str] = normalize_identifier,
        event_ids: Callable[[], str] | None = None,
    ) -> None:
        """Initialize the password recovery lifecycle service."""
        if lifetime <= timedelta(0):
            msg = "RecoveryTokenService.lifetime must be positive"
            raise ImproperConfigurationError(msg)
        if return_url is not None and not _approved_return_url(return_url):
            msg = "RecoveryTokenService.return_url must be an approved HTTP(S) URL"
            raise ImproperConfigurationError(msg)
        self._accounts = accounts
        self._store = store
        self._hasher = hasher
        self._tokens = tokens
        self._password_policy = password_policy if password_policy is not None else PasswordPolicy()
        self._lifetime = lifetime
        self._maximum_attempts = maximum_attempts
        self._return_url = return_url
        self._events: SecurityEventSink = events if events is not None else NoOpSecurityEventSink()
        self._rate_limits = rate_limits
        self._on_notification = on_notification
        self._on_sessions_revoked = on_sessions_revoked
        self._clock: Callable[[], datetime] = clock or utc_now
        self._normalizer = normalizer
        self._event_ids: Callable[[], str] = event_ids or _new_event_id

    async def request_recovery(
        self,
        identifier: str,
        *,
        now: datetime | None = None,
        client_key: str | None = None,
    ) -> LifecycleAccepted | RateLimited | VerificationUnavailable:
        """Initiate password recovery with enumeration-resistant constant-shape responses."""
        try:
            occurred_at = aware_utc(self._clock() if now is None else now)
            normalized = self._normalizer(identifier)
        except (TypeError, UnicodeError, ValueError):
            return LifecycleAccepted()
        if not is_strict_text(normalized):
            return LifecycleAccepted()
        limited = await _check_rate_limit(self._rate_limits, RECOVERY, client_key=client_key, identifier=normalized)
        if limited is not None:
            return limited
        try:
            delivery = self._tokens.issue(
                TokenPurpose.RECOVERY,
                now=occurred_at,
                lifetime=self._lifetime,
                template="local.recovery",
                destination=normalized,
                return_url=self._return_url,
                maximum_attempts=self._maximum_attempts,
            )
            account = await self._accounts.find_for_login(normalized)
            if account is not None and account.active:
                issue, notification = delivery.bind(account.account_id, security_epoch=account.security_epoch)
                event = SecurityEvent(
                    event_id=self._event_ids(),
                    occurred_at=occurred_at,
                    operation=RECOVERY,
                    outcome="issued",
                    account_id=account.account_id,
                    mechanism="password",
                )
                await self._store.issue_recovery_token(
                    issue,
                    notification=notification,
                    event=event,
                    now=occurred_at,
                )
                await emit_security_event(self._events, event)
                if self._on_notification is not None:
                    await _dispatch_notification(self._on_notification, notification)
        except Exception:
            _logger.exception("Recovery request failed")
            return VerificationUnavailable()
        return LifecycleAccepted()

    async def reset_password(
        self,
        token: str,
        new_password: str,
        *,
        normalized_identifier: str | None = None,
        now: datetime | None = None,
        client_key: str | None = None,
    ) -> PasswordResetOutcome | PasswordPolicyDecision | RateLimited | VerificationUnavailable:
        """Consume a recovery token, replace the password hash, bump security epoch, and revoke sessions."""
        try:
            occurred_at = aware_utc(self._clock() if now is None else now)
        except (AttributeError, TypeError, ValueError):
            return PasswordResetOutcome(PasswordResetStatus.INVALID)
        limited = await _check_rate_limit(
            self._rate_limits, PASSWORD_RESET, client_key=client_key, identifier=normalized_identifier
        )
        if limited is not None:
            return limited
        try:
            policy_decision = self._password_policy.check(new_password, normalized_identifier=normalized_identifier)
        except Exception:
            _logger.exception("Password policy check failed")
            return VerificationUnavailable()
        if not policy_decision.accepted:
            return policy_decision
        proof = self._tokens.proof(token, expected_purpose=TokenPurpose.RECOVERY)
        if proof is None:
            return PasswordResetOutcome(PasswordResetStatus.INVALID)
        try:
            password_hash = await _hash_password(self._hasher, new_password)
            event = SecurityEvent(
                event_id=self._event_ids(),
                occurred_at=occurred_at,
                operation=PASSWORD_RESET,
                outcome="reset",
                mechanism="password",
            )
            outcome = await self._store.consume_recovery_token_and_reset_password(
                proof,
                password_hash=password_hash,
                now=occurred_at,
                event=event,
            )
        except Exception:
            _logger.exception("Password reset failed")
            return VerificationUnavailable()
        await emit_security_event(
            self._events,
            SecurityEvent(
                event_id=self._event_ids(),
                occurred_at=occurred_at,
                operation=PASSWORD_RESET,
                outcome=outcome.status.value,
                account_id=outcome.account_id,
                mechanism="password",
            ),
        )
        if (
            outcome.status is PasswordResetStatus.RESET
            and outcome.account_id is not None
            and outcome.security_epoch is not None
            and self._on_sessions_revoked is not None
        ):
            await _invoke_session_revocation(self._on_sessions_revoked, outcome.account_id, outcome.security_epoch)
        return outcome


class PasswordChangeService:
    """Apply authenticated or administrative password changes with atomic security-epoch invalidation."""

    __slots__ = (
        "_clock",
        "_event_ids",
        "_events",
        "_evidence_ttl",
        "_hasher",
        "_on_sessions_revoked",
        "_password_policy",
        "_store",
    )

    def __init__(
        self,
        store: PasswordCredentialStore,
        hasher: PasswordHasher,
        *,
        password_policy: PasswordPolicy | None = None,
        evidence_ttl: timedelta = DEFAULT_REAUTHENTICATION_TTL,
        events: SecurityEventSink | None = None,
        on_sessions_revoked: Callable[[str, int], Awaitable[None]] | None = None,
        clock: Callable[[], datetime] | None = None,
        event_ids: Callable[[], str] | None = None,
    ) -> None:
        """Initialize the password-change service."""
        if evidence_ttl <= timedelta(0) or evidence_ttl > DEFAULT_REAUTHENTICATION_TTL:
            msg = "PasswordChangeService.evidence_ttl must be positive and at most 5 minutes"
            raise ImproperConfigurationError(msg)
        self._store = store
        self._hasher = hasher
        self._password_policy = password_policy if password_policy is not None else PasswordPolicy()
        self._evidence_ttl = evidence_ttl
        self._events: SecurityEventSink = events if events is not None else NoOpSecurityEventSink()
        self._on_sessions_revoked = on_sessions_revoked
        self._clock: Callable[[], datetime] = clock or utc_now
        self._event_ids: Callable[[], str] = event_ids or _new_event_id

    async def change(
        self,
        account_id: str,
        new_password: str,
        *,
        proof: PasswordReauthenticationProof,
        normalized_identifier: str | None = None,
        now: datetime | None = None,
    ) -> (
        PasswordChangeOutcome
        | PasswordPolicyDecision
        | InvalidCredentials
        | LifecycleRejected
        | VerificationUnavailable
    ):
        """Change a password after recent reauthentication proof and bump the account's security epoch."""
        try:
            occurred_at = aware_utc(self._clock() if now is None else now)
        except (AttributeError, TypeError, ValueError):
            return LifecycleRejected()
        if not self._proof_is_fresh(account_id, proof, occurred_at):
            return InvalidCredentials()
        return await self._replace_password(
            account_id,
            new_password,
            expected_epoch=proof.security_epoch,
            normalized_identifier=normalized_identifier,
            occurred_at=occurred_at,
            operation="local.password.change",
        )

    async def force_reset(
        self,
        account_id: str,
        new_password: str,
        *,
        expected_epoch: int,
        normalized_identifier: str | None = None,
        now: datetime | None = None,
    ) -> PasswordChangeOutcome | PasswordPolicyDecision | LifecycleRejected | VerificationUnavailable:
        """Perform an application-authorized password replacement and bump the account's security epoch."""
        try:
            occurred_at = aware_utc(self._clock() if now is None else now)
        except (AttributeError, TypeError, ValueError):
            return LifecycleRejected()
        return await self._replace_password(
            account_id,
            new_password,
            expected_epoch=expected_epoch,
            normalized_identifier=normalized_identifier,
            occurred_at=occurred_at,
            operation="local.password.force_reset",
        )

    def _proof_is_fresh(
        self,
        account_id: str,
        proof: PasswordReauthenticationProof,
        now: datetime,
    ) -> bool:
        try:
            same_account = hmac.compare_digest(proof.account_id.encode("utf-8"), account_id.encode("utf-8"))
        except UnicodeEncodeError:
            return False
        if not same_account:
            return False
        if proof.authenticated_at > now or now >= proof.expires_at:
            return False
        return (now - proof.authenticated_at) <= self._evidence_ttl

    async def _replace_password(
        self,
        account_id: str,
        new_password: str,
        *,
        expected_epoch: int,
        normalized_identifier: str | None,
        occurred_at: datetime,
        operation: str,
    ) -> PasswordChangeOutcome | PasswordPolicyDecision | LifecycleRejected | VerificationUnavailable:
        if not is_strict_text(account_id) or not valid_security_epoch(expected_epoch):
            return LifecycleRejected()
        if expected_epoch >= MAX_SECURITY_EPOCH:
            return PasswordChangeOutcome(PasswordChangeStatus.EPOCH_EXHAUSTED)
        try:
            policy_decision = self._password_policy.check(new_password, normalized_identifier=normalized_identifier)
        except Exception:
            _logger.exception("Password policy check failed")
            return VerificationUnavailable()
        if not policy_decision.accepted:
            return policy_decision
        try:
            password_hash = await _hash_password(self._hasher, new_password)
            event = SecurityEvent(
                event_id=self._event_ids(),
                occurred_at=occurred_at,
                operation=operation,
                outcome="changed",
                account_id=account_id,
                mechanism="password",
            )
            outcome = await self._store.replace_password_and_bump_epoch(
                account_id,
                password_hash,
                expected_epoch=expected_epoch,
                event=event,
            )
        except Exception:
            _logger.exception("Password change failed for account %r", account_id)
            return VerificationUnavailable()
        await emit_security_event(
            self._events,
            SecurityEvent(
                event_id=self._event_ids(),
                occurred_at=occurred_at,
                operation=operation,
                outcome=outcome.status.value,
                account_id=account_id,
                mechanism="password",
            ),
        )
        if (
            outcome.status is PasswordChangeStatus.CHANGED
            and outcome.security_epoch is not None
            and self._on_sessions_revoked is not None
        ):
            await _invoke_session_revocation(self._on_sessions_revoked, account_id, outcome.security_epoch)
        return outcome


_logger = logging.getLogger(__name__)


def _new_event_id() -> str:
    return uuid.uuid4().hex


async def _hash_password(hasher: PasswordHasher, password: str) -> str:
    ahash = getattr(hasher, "ahash", None)
    if callable(ahash):
        async_result: Any = ahash(password)
        if inspect.isawaitable(async_result):
            return cast("str", await async_result)
        return cast("str", async_result)
    sync_result: Any = await run_sync(hasher.hash, password)
    if inspect.isawaitable(sync_result):
        return cast("str", await sync_result)
    return cast("str", sync_result)


async def _check_rate_limit(
    guard: OperationRateLimitGuard | None,
    operation: str,
    *,
    client_key: str | None,
    identifier: str | None,
) -> RateLimited | VerificationUnavailable | None:
    if guard is None:
        return None
    decision = await guard.check(operation, client_key=client_key, identifier=identifier)
    if isinstance(decision, RateLimitUnavailable):
        return VerificationUnavailable(retry_after=decision.retry_after)
    return decision


async def _dispatch_notification(
    callback: Callable[[NotificationCommand], Awaitable[None]],
    notification: NotificationCommand,
) -> None:
    try:
        await callback(notification)
    except Exception:
        _logger.exception("Notification callback failed for template %r", notification.template)


async def _invoke_session_revocation(
    callback: Callable[[str, int], Awaitable[None]],
    account_id: str,
    security_epoch: int,
) -> None:
    try:
        await callback(account_id, security_epoch)
    except Exception:
        _logger.exception("Session revocation callback failed for account %r", account_id)
