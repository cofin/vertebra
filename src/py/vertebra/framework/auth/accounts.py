"""First-party account lifecycle flows, purpose tokens, password policy, and reference stores."""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import inspect
import logging
import secrets
import threading
import unicodedata
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Generic, Protocol, cast, runtime_checkable
from urllib.parse import urlencode, urlsplit, urlunsplit

import anyio
import msgspec

from vertebra.framework.email.base import EmailMessage
from vertebra.framework.security._policy import InvalidCredentials, VerificationUnavailable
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
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from typing_extensions import TypeVar as _TypeVar

    UserT = _TypeVar("UserT", default=Any)

__all__ = (
    "DEFAULT_REAUTHENTICATION_TTL",
    "DEFAULT_TOKEN_ATTEMPTS",
    "AccountLookup",
    "InvalidInvitation",
    "LifecycleAccepted",
    "LifecycleRejected",
    "LocalAccountState",
    "LoginMethod",
    "LoginMethodStore",
    "MemoryAccountStore",
    "MemoryPurposeTokenStore",
    "NotificationCommand",
    "PasswordChangeOutcome",
    "PasswordChangeService",
    "PasswordChangeStatus",
    "PasswordCredentialState",
    "PasswordCredentialStore",
    "PasswordHasher",
    "PasswordHashingUnavailableError",
    "PasswordPolicy",
    "PasswordPolicyDecision",
    "PasswordPolicyViolation",
    "PasswordReauthenticationProof",
    "PasswordResetOutcome",
    "PasswordResetStatus",
    "PasswordVerificationResult",
    "PendingTokenIssue",
    "PurposeTokenCodec",
    "PurposeTokenDelivery",
    "PurposeTokenGenerationError",
    "PurposeTokenProof",
    "RecoveryTokenService",
    "RecoveryTokenStore",
    "RegistrationMode",
    "RegistrationOutcome",
    "RegistrationService",
    "RegistrationStatus",
    "RegistrationStore",
    "RevokeLoginMethodOutcome",
    "RevokeLoginMethodStatus",
    "TokenIssue",
    "TokenPurpose",
    "VerificationOutcome",
    "VerificationStatus",
    "VerificationTokenService",
    "VerificationTokenStore",
    "normalize_identifier",
)

DEFAULT_TOKEN_ATTEMPTS = 5
DEFAULT_REAUTHENTICATION_TTL = timedelta(minutes=5)


class TokenPurpose(StrEnum):
    """Closed namespaces for purpose-bound one-time account lifecycle tokens."""

    INVITATION = "invitation"
    VERIFICATION = "verification"
    RECOVERY = "recovery"


class RegistrationMode(StrEnum):
    """Supported self-service account registration policies."""

    OPEN = "open"
    INVITATION_ONLY = "invitation_only"
    CLOSED = "closed"


class RegistrationStatus(StrEnum):
    """Atomic registration store outcomes."""

    CREATED = "created"
    DUPLICATE = "duplicate"
    INVALID_INVITATION = "invalid_invitation"
    CLOSED = "closed"


class VerificationStatus(StrEnum):
    """Atomic verification-token consumption outcomes."""

    CONSUMED = "consumed"
    INVALID = "invalid"
    EXPIRED = "expired"
    USED = "used"


class PasswordResetStatus(StrEnum):
    """Atomic recovery-token consumption and password-reset outcomes."""

    RESET = "reset"
    INVALID = "invalid"
    EXPIRED = "expired"
    USED = "used"
    CONFLICT = "conflict"
    EPOCH_EXHAUSTED = "epoch_exhausted"


class PasswordChangeStatus(StrEnum):
    """Atomic password-change outcomes."""

    CHANGED = "changed"
    CONFLICT = "conflict"
    NOT_FOUND = "not_found"
    EPOCH_EXHAUSTED = "epoch_exhausted"


class RevokeLoginMethodStatus(StrEnum):
    """Atomic login-method revocation outcomes."""

    REVOKED = "revoked"
    NOT_FOUND = "not_found"
    FINAL_METHOD = "final_method"


class PasswordPolicyViolation(StrEnum):
    """Secret-free reasons a candidate password fails policy validation."""

    TOO_SHORT = "too_short"
    TOO_LONG = "too_long"
    TOO_MANY_BYTES = "too_many_bytes"
    INVALID_TEXT = "invalid_text"
    MATCHES_IDENTIFIER = "matches_identifier"
    COMPROMISED = "compromised"


class PasswordHashingUnavailableError(RuntimeError):
    """Raised when bounded password hashing cannot complete."""

    def __init__(self, message: str = "Password hashing unavailable") -> None:
        """Initialize a stable secret-free hashing error."""
        super().__init__(message)


class PurposeTokenGenerationError(RuntimeError):
    """Raised when a configured entropy source fails while minting a purpose token."""

    def __init__(self) -> None:
        """Initialize a stable secret-free token generation error."""
        super().__init__("Purpose token generation unavailable")


def normalize_identifier(value: str) -> str:
    """Apply NFKC compatibility normalization, outer whitespace trimming, and case folding.

    Args:
        value: Raw account identifier submitted by a caller.

    Returns:
        Normalized identifier text.

    Raises:
        ValueError: When ``value`` is not a strict ``str``.
    """
    raw: object = value
    if type(raw) is not str:
        msg = "Identifier normalization requires text"
        raise ValueError(msg)
    return unicodedata.normalize("NFKC", value).strip().casefold()


class PasswordPolicyDecision(msgspec.Struct, frozen=True):
    """Secret-free immutable password-policy evaluation result."""

    violations: frozenset[PasswordPolicyViolation] = msgspec.field(default_factory=frozenset)

    @property
    def accepted(self) -> bool:
        """Return True when no policy violations were reported."""
        return not self.violations


class PasswordPolicy(msgspec.Struct, frozen=True, gc=False):
    """Length-first NIST-aligned password policy without brittle composition rules."""

    minimum_length: int = 12
    maximum_length: int = 128
    maximum_bytes: int = 1024
    normalizer: Callable[[str], str] = normalize_identifier
    compromised: Callable[[str], bool] | None = None

    def __post_init__(self) -> None:
        """Reject contradictory length bounds or non-callable hooks."""
        if (
            type(self.minimum_length) is not int
            or type(self.maximum_length) is not int
            or type(self.maximum_bytes) is not int
            or self.minimum_length < 1
            or self.maximum_length < self.minimum_length
            or not 1 <= self.maximum_bytes <= _MAXIMUM_PASSWORD_BYTES
        ):
            msg = "PasswordPolicy bounds must be positive, ordered, and at most 1024 UTF-8 bytes"
            raise ImproperConfigurationError(msg)

    def check(self, password: str, *, normalized_identifier: str | None = None) -> PasswordPolicyDecision:
        """Evaluate ``password`` without retaining or echoing its value.

        Args:
            password: Candidate plaintext password.
            normalized_identifier: Optional normalized account identifier rejected when equal.

        Returns:
            ``PasswordPolicyDecision`` with any detected violations.
        """
        raw: object = password
        if type(raw) is not str:
            return PasswordPolicyDecision(frozenset({PasswordPolicyViolation.INVALID_TEXT}))
        violations: set[PasswordPolicyViolation] = set()
        if len(password) < self.minimum_length:
            violations.add(PasswordPolicyViolation.TOO_SHORT)
        if len(password) > self.maximum_length:
            violations.add(PasswordPolicyViolation.TOO_LONG)
        try:
            encoded = password.encode("utf-8")
        except UnicodeEncodeError:
            violations.add(PasswordPolicyViolation.INVALID_TEXT)
        else:
            if len(encoded) > self.maximum_bytes:
                violations.add(PasswordPolicyViolation.TOO_MANY_BYTES)
        if normalized_identifier is not None:
            try:
                candidate = self.normalizer(password).encode("utf-8")
                expected = self.normalizer(normalized_identifier).encode("utf-8")
            except (TypeError, UnicodeError, ValueError):
                violations.add(PasswordPolicyViolation.INVALID_TEXT)
            else:
                if hmac.compare_digest(candidate, expected):
                    violations.add(PasswordPolicyViolation.MATCHES_IDENTIFIER)
        if not violations and self.compromised is not None:
            is_compromised: object = self.compromised(password)
            if type(is_compromised) is not bool:
                msg = "PasswordPolicy.compromised predicate must return bool"
                raise ImproperConfigurationError(msg)
            if is_compromised:
                violations.add(PasswordPolicyViolation.COMPROMISED)
        return PasswordPolicyDecision(frozenset(violations))


class PasswordVerificationResult(msgspec.Struct, frozen=True, gc=False):
    """Sanitized password verification decision with optional parameter-upgrade rehash."""

    verified: bool
    replacement_hash: str | None = None

    def __post_init__(self) -> None:
        """Allow a replacement hash only when verification succeeded."""
        if self.replacement_hash is not None and not self.verified:
            msg = "Only verified passwords may carry a replacement hash"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Return a redacted representation omitting any replacement hash secret."""
        replacement = "<redacted>" if self.replacement_hash is not None else None
        return f"PasswordVerificationResult(verified={self.verified!r}, replacement_hash={replacement!r})"


@runtime_checkable
class PasswordHasher(Protocol):
    """Protocol for memory-hard password hashers supporting transparent rehashing."""

    def hash(self, password: str) -> str:
        """Compute an encoded password hash containing algorithm parameters and salt."""
        ...

    def verify(self, password: str, stored_hash: str | None) -> PasswordVerificationResult:
        """Verify ``password`` against ``stored_hash`` with constant work on missing/malformed hashes."""
        ...


class LifecycleAccepted(msgspec.Struct, frozen=True, gc=False):
    """Shared enumeration-resistant acknowledgement for account lifecycle requests."""

    detail: str = "If eligible, the request will be processed."


class InvalidInvitation(msgspec.Struct, frozen=True, gc=False):
    """Generic invitation rejection omitting expiry, replay, or existence detail."""

    detail: str = "Invitation is invalid or unavailable."


class LifecycleRejected(msgspec.Struct, frozen=True, gc=False):
    """Generic rejection for malformed or disabled lifecycle requests."""

    detail: str = "The request is invalid."


class _LocalAccountStateBase(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Shared projection fields for local account state."""

    account_id: str
    normalized_identifier: str
    display_name: str | None = None
    active: bool = True
    verified: bool = False
    security_epoch: int = 0

    def __post_init__(self) -> None:
        """Validate account identifiers, boolean flags, and non-negative security epoch."""
        if (
            not _is_strict_text(self.account_id)
            or not _is_strict_text(self.normalized_identifier)
            or not _valid_security_epoch(self.security_epoch)
        ):
            msg = "LocalAccountState requires valid identifiers and security epoch"
            raise ValueError(msg)


if TYPE_CHECKING:

    class LocalAccountState(_LocalAccountStateBase, Generic[UserT], frozen=True, gc=False, kw_only=True):
        """Application-owned account projection used across authentication and lifecycle services."""

        user: UserT | None = None

else:

    class LocalAccountState[UserT](_LocalAccountStateBase, frozen=True, gc=False, kw_only=True):
        """Application-owned account projection used across authentication and lifecycle services."""

        user: UserT | None = None

        def __repr__(self) -> str:
            """Return a representation omitting the attached domain user object."""
            return (
                f"LocalAccountState(account_id={self.account_id!r}, "
                f"normalized_identifier={self.normalized_identifier!r}, "
                f"display_name={self.display_name!r}, active={self.active!r}, "
                f"verified={self.verified!r}, security_epoch={self.security_epoch!r})"
            )


class LoginMethod(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """One active login or MFA method enrolled on an account."""

    method_id: str
    kind: str
    created_at: datetime
    display_name: str | None = None

    def __post_init__(self) -> None:
        """Validate identifiers and normalize ``created_at`` to UTC."""
        if not _is_strict_text(self.method_id) or not _is_strict_text(self.kind):
            msg = "LoginMethod requires non-empty method_id and kind"
            raise ValueError(msg)
        utc_created = _aware_utc(self.created_at)
        if utc_created is not self.created_at:
            msgspec.structs.force_setattr(self, "created_at", utc_created)


class PasswordCredentialState(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Atomic password hash, account eligibility, and security-epoch snapshot."""

    password_hash: str
    security_epoch: int
    active: bool = True
    verified: bool = True

    def __post_init__(self) -> None:
        """Validate hash text, security epoch, and boolean flags."""
        if not _is_strict_text(self.password_hash) or not _valid_security_epoch(self.security_epoch):
            msg = "PasswordCredentialState requires a hash and valid security epoch"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Return a redacted representation omitting ``password_hash``."""
        return (
            f"PasswordCredentialState(password_hash=<redacted>, security_epoch={self.security_epoch!r}, "
            f"active={self.active!r}, verified={self.verified!r})"
        )


class PasswordReauthenticationProof(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Recent account- and epoch-bound password verification proof for sensitive mutations."""

    account_id: str
    security_epoch: int
    authenticated_at: datetime
    expires_at: datetime

    def __post_init__(self) -> None:
        """Validate identity, epoch, and bounded forward lifetime."""
        auth_utc = _aware_utc(self.authenticated_at)
        exp_utc = _aware_utc(self.expires_at)
        if (
            not _is_strict_text(self.account_id)
            or not _valid_security_epoch(self.security_epoch)
            or exp_utc <= auth_utc
            or exp_utc - auth_utc > DEFAULT_REAUTHENTICATION_TTL
        ):
            msg = "PasswordReauthenticationProof requires valid account, epoch, and <= 5m lifetime"
            raise ValueError(msg)
        if auth_utc is not self.authenticated_at:
            msgspec.structs.force_setattr(self, "authenticated_at", auth_utc)
        if exp_utc is not self.expires_at:
            msgspec.structs.force_setattr(self, "expires_at", exp_utc)


class RegistrationOutcome(msgspec.Struct, frozen=True):
    """Atomic registration store result."""

    status: RegistrationStatus
    account: LocalAccountState[Any] | None = None

    def __post_init__(self) -> None:
        """Require an account projection if and only if registration created one."""
        if (self.status is RegistrationStatus.CREATED) != (self.account is not None):
            msg = "Created registration outcomes require exactly one account"
            raise ValueError(msg)


class VerificationOutcome(msgspec.Struct, frozen=True, gc=False):
    """Atomic verification-token consumption result."""

    status: VerificationStatus
    account_id: str | None = None
    security_epoch: int | None = None

    def __post_init__(self) -> None:
        """Require account and epoch payload if and only if status is CONSUMED."""
        consumed = self.status is VerificationStatus.CONSUMED
        has_both = self.account_id is not None and self.security_epoch is not None
        if consumed != has_both or (not consumed and (self.account_id is not None or self.security_epoch is not None)):
            msg = "Consumed verification outcomes require exactly one account_id and security_epoch"
            raise ValueError(msg)
        if consumed and (not _is_strict_text(self.account_id) or not _valid_security_epoch(self.security_epoch)):
            msg = "Consumed verification outcome carries invalid account_id or security_epoch"
            raise ValueError(msg)


class PasswordResetOutcome(msgspec.Struct, frozen=True, gc=False):
    """Atomic recovery-token consumption and password-reset result."""

    status: PasswordResetStatus
    account_id: str | None = None
    security_epoch: int | None = None

    def __post_init__(self) -> None:
        """Require account and epoch payload if and only if status is RESET."""
        reset = self.status is PasswordResetStatus.RESET
        has_both = self.account_id is not None and self.security_epoch is not None
        if reset != has_both or (not reset and (self.account_id is not None or self.security_epoch is not None)):
            msg = "Reset password outcomes require exactly one account_id and security_epoch"
            raise ValueError(msg)
        if reset and (not _is_strict_text(self.account_id) or not _valid_security_epoch(self.security_epoch)):
            msg = "Reset password outcome carries invalid account_id or security_epoch"
            raise ValueError(msg)


class PasswordChangeOutcome(msgspec.Struct, frozen=True, gc=False):
    """Atomic password replacement and epoch-bump result."""

    status: PasswordChangeStatus
    security_epoch: int | None = None

    def __post_init__(self) -> None:
        """Require a valid security epoch if and only if status is CHANGED."""
        changed = self.status is PasswordChangeStatus.CHANGED
        if changed != (self.security_epoch is not None) or (changed and not _valid_security_epoch(self.security_epoch)):
            msg = "Changed password outcomes require exactly one valid security_epoch"
            raise ValueError(msg)


class RevokeLoginMethodOutcome(msgspec.Struct, frozen=True, gc=False):
    """Atomic login-method revocation result."""

    status: RevokeLoginMethodStatus


class PendingTokenIssue(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Account-unbound digest-only purpose token ready for atomic registration or binding."""

    token_id: str
    digest: bytes
    purpose: TokenPurpose
    expires_at: datetime
    maximum_attempts: int = DEFAULT_TOKEN_ATTEMPTS

    def __post_init__(self) -> None:
        """Validate digest width, purpose prefix, attempt limit, and UTC expiry."""
        _validate_token_issue_fields(self)
        utc_expiry = _aware_utc(self.expires_at)
        if utc_expiry is not self.expires_at:
            msgspec.structs.force_setattr(self, "expires_at", utc_expiry)

    def bind(self, account_id: str, *, security_epoch: int | None = None) -> TokenIssue:
        """Bind this pending issue to an application-allocated ``account_id``."""
        return TokenIssue(
            token_id=self.token_id,
            digest=self.digest,
            purpose=self.purpose,
            expires_at=self.expires_at,
            maximum_attempts=self.maximum_attempts,
            account_id=account_id,
            issued_security_epoch=security_epoch,
        )

    def __repr__(self) -> str:
        """Return a redacted representation omitting ``digest``."""
        return (
            f"PendingTokenIssue(token_id={self.token_id!r}, digest=<redacted>, "
            f"purpose={self.purpose!r}, expires_at={self.expires_at!r}, maximum_attempts={self.maximum_attempts!r})"
        )


class TokenIssue(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Account-bound digest-only purpose token accepted by atomic stores."""

    token_id: str
    digest: bytes
    purpose: TokenPurpose
    expires_at: datetime
    maximum_attempts: int
    account_id: str
    issued_security_epoch: int | None = None

    def __post_init__(self) -> None:
        """Validate token material, account binding, and recovery-epoch constraint."""
        _validate_token_issue_fields(self)
        utc_expiry = _aware_utc(self.expires_at)
        if utc_expiry is not self.expires_at:
            msgspec.structs.force_setattr(self, "expires_at", utc_expiry)
        recovery_epoch_ok = self.purpose is not TokenPurpose.RECOVERY or _valid_security_epoch(
            self.issued_security_epoch
        )
        non_recovery_ok = self.purpose is TokenPurpose.RECOVERY or self.issued_security_epoch is None
        if not _is_strict_text(self.account_id) or not recovery_epoch_ok or not non_recovery_ok:
            msg = "TokenIssue account_id or issued_security_epoch is invalid for its purpose"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Return a redacted representation omitting ``digest``."""
        return (
            f"TokenIssue(token_id={self.token_id!r}, digest=<redacted>, purpose={self.purpose!r}, "
            f"account_id={self.account_id!r}, expires_at={self.expires_at!r})"
        )


class PurposeTokenProof(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Parsed lookup identifier and keyed HMAC digest passed to atomic token stores."""

    token_id: str
    digest: bytes
    purpose: TokenPurpose

    def __post_init__(self) -> None:
        """Validate purpose prefix and exact 32-byte HMAC-SHA256 digest."""
        if (
            type(self.purpose) is not TokenPurpose
            or not _valid_token_id(self.token_id, purpose=self.purpose)
            or type(self.digest) is not bytes
            or len(self.digest) != _DIGEST_BYTES
        ):
            msg = "Invalid PurposeTokenProof"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Return a redacted representation omitting ``digest``."""
        return f"PurposeTokenProof(token_id={self.token_id!r}, digest=<redacted>, purpose={self.purpose!r})"


class NotificationCommand(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Delivery-neutral notification payload carrying a one-time purpose token."""

    template: str
    destination: str
    token: str
    expires_at: datetime
    return_url: str | None = None

    def __post_init__(self) -> None:
        """Validate template, destination, token, UTC expiry, and optional HTTP(S) callback URL."""
        if not _is_strict_text(self.template) or not _is_strict_text(self.token):
            msg = "NotificationCommand template and token must be non-empty"
            raise ValueError(msg)
        if not _is_strict_context_text(self.destination):
            msg = "NotificationCommand destination must be bounded control-free text"
            raise ValueError(msg)
        utc_expiry = _aware_utc(self.expires_at)
        if utc_expiry is not self.expires_at:
            msgspec.structs.force_setattr(self, "expires_at", utc_expiry)
        if self.return_url is not None and not _approved_return_url(self.return_url):
            msg = "NotificationCommand.return_url must be an absolute HTTP(S) URL without credentials or fragments"
            raise ValueError(msg)

    def to_email_message(
        self,
        *,
        subject: str | None = None,
        from_email: str = "",
        text_body: str | None = None,
        html_body: str | None = None,
        action_url: str | None = None,
        reply_to: str | None = None,
    ) -> EmailMessage:
        """Convert this notification command into a transactional ``EmailMessage`` for ``EmailService``.

        Args:
            subject: Optional override for the email subject line.
            from_email: Sender address; empty string delegates to ``EmailConfig.default_from``.
            text_body: Optional custom plain-text body overriding the default template copy.
            html_body: Optional HTML body.
            action_url: Optional explicit link base URL overriding ``return_url`` when building links.
            reply_to: Optional Reply-To email address.

        Returns:
            An ``EmailMessage`` ready for ``EmailService.send`` or ``EmailService.enqueue``.
        """
        resolved_subject = (
            subject
            if subject is not None
            else _DEFAULT_NOTIFICATION_SUBJECTS.get(self.template, f"Account notification: {self.template}")
        )
        link_base = action_url if action_url is not None else self.return_url
        action_link = _append_token_query(link_base, self.token) if link_base is not None else None
        if text_body is not None:
            resolved_body = text_body
        else:
            lines = [f"Template: {self.template}"]
            if action_link is not None:
                lines.append(f"Action link: {action_link}")
            lines.append(f"Token: {self.token}")
            lines.append(f"Expires at: {self.expires_at.isoformat()}")
            resolved_body = "\n".join(lines)
        return EmailMessage(
            subject=resolved_subject,
            to=(self.destination,),
            from_email=from_email,
            text_body=resolved_body,
            html_body=html_body,
            reply_to=reply_to,
            tags={"template": self.template},
            metadata={"expires_at": self.expires_at.isoformat()},
        )

    def __repr__(self) -> str:
        """Return a redacted representation omitting ``destination`` and ``token``."""
        return (
            f"NotificationCommand(template={self.template!r}, destination=<redacted>, "
            f"token=<redacted>, expires_at={self.expires_at!r}, return_url={self.return_url!r})"
        )


class PurposeTokenDelivery(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Paired digest-only token storage record and outbound notification plan."""

    issue: PendingTokenIssue
    notification: NotificationCommand

    def bind(self, account_id: str, *, security_epoch: int | None = None) -> tuple[TokenIssue, NotificationCommand]:
        """Bind the pending storage issue to ``account_id`` while preserving its notification."""
        return self.issue.bind(account_id, security_epoch=security_epoch), self.notification


class PurposeTokenCodec:
    """Issue and verify purpose-bound opaque one-time tokens with digest-only storage."""

    __slots__ = ("_entropy", "_pepper")

    def __init__(
        self,
        pepper: bytes | str,
        *,
        entropy: Callable[[int], bytes] = secrets.token_bytes,
    ) -> None:
        """Initialize the codec with a strong HMAC pepper (>= 32 bytes) and entropy source.

        Args:
            pepper: Secret bytes or UTF-8 string of at least 32 bytes.
            entropy: Cryptographic byte generator defaulting to ``secrets.token_bytes``.

        Raises:
            ImproperConfigurationError: When ``pepper`` is shorter than 32 bytes or ``entropy`` is invalid.
        """
        raw_pepper = pepper.encode("utf-8") if isinstance(pepper, str) else bytes(pepper)
        if len(raw_pepper) < _MINIMUM_PEPPER_BYTES:
            msg = f"PurposeTokenCodec pepper must be at least {_MINIMUM_PEPPER_BYTES} bytes"
            raise ImproperConfigurationError(msg)
        self._pepper = raw_pepper
        self._entropy = entropy

    def issue(
        self,
        purpose: TokenPurpose,
        *,
        now: datetime,
        lifetime: timedelta,
        template: str,
        destination: str,
        return_url: str | None = None,
        maximum_attempts: int = DEFAULT_TOKEN_ATTEMPTS,
    ) -> PurposeTokenDelivery:
        """Mint one digest-bound purpose token and its outbound notification command.

        Args:
            purpose: Closed token namespace (invitation, verification, or recovery).
            now: Timezone-aware issuance timestamp.
            lifetime: Positive token validity duration.
            template: Notification template identifier.
            destination: Delivery target (for example, normalized email address).
            return_url: Optional approved HTTP(S) callback URL.
            maximum_attempts: Positive bounded consumption attempt budget.

        Returns:
            ``PurposeTokenDelivery`` pairing the digest-only ``PendingTokenIssue`` with ``NotificationCommand``.
        """
        if type(purpose) is not TokenPurpose:
            msg = "Purpose token namespace must be a TokenPurpose"
            raise ValueError(msg)
        issued_at = _aware_utc(now)
        if type(lifetime) is not timedelta or lifetime <= timedelta(0):
            msg = "Purpose token lifetime must be a positive timedelta"
            raise ValueError(msg)
        if type(maximum_attempts) is not int or not 1 <= maximum_attempts <= _MAXIMUM_TOKEN_ATTEMPTS:
            msg = f"Purpose token maximum_attempts must be between 1 and {_MAXIMUM_TOKEN_ATTEMPTS}"
            raise ValueError(msg)
        lookup = self._read_entropy(_LOOKUP_BYTES)
        secret = self._read_entropy(_SECRET_BYTES)
        lookup_segment = _encode_b64url(lookup)
        secret_segment = _encode_b64url(secret)
        token_id = f"{purpose.value}_{lookup_segment}"
        raw_token = f"{token_id}.{secret_segment}"
        expires_at = issued_at + lifetime
        issue = PendingTokenIssue(
            token_id=token_id,
            digest=self._digest(purpose, lookup, secret),
            purpose=purpose,
            expires_at=expires_at,
            maximum_attempts=maximum_attempts,
        )
        notification = NotificationCommand(
            template=template,
            destination=destination,
            token=raw_token,
            expires_at=expires_at,
            return_url=return_url,
        )
        return PurposeTokenDelivery(issue=issue, notification=notification)

    def proof(self, token: object, *, expected_purpose: TokenPurpose) -> PurposeTokenProof | None:
        """Parse and compute a constant-work storage proof for ``token``, or return ``None``.

        Every rejected input still executes one HMAC-SHA256 digest over dummy bytes so
        response timing does not separate malformed tokens from wrong-purpose tokens.
        """
        if type(expected_purpose) is not TokenPurpose:
            msg = "expected_purpose must be a TokenPurpose"
            raise ValueError(msg)
        lookup = _DUMMY_LOOKUP
        secret = _DUMMY_SECRET
        token_id = ""
        valid = False
        if type(token) is str:
            expected_prefix = f"{expected_purpose.value}_"
            left, dot, secret_segment = token.partition(".")
            purpose_prefix, sep, lookup_segment = left.partition("_")
            decoded_lookup = _decode_b64url(lookup_segment, expected_bytes=_LOOKUP_BYTES)
            decoded_secret = _decode_b64url(secret_segment, expected_bytes=_SECRET_BYTES)
            try:
                prefix_matches = hmac.compare_digest(
                    purpose_prefix.encode("utf-8"),
                    expected_purpose.value.encode("utf-8"),
                )
            except UnicodeEncodeError:
                prefix_matches = False
            valid = (
                dot == "."
                and "." not in secret_segment
                and sep == "_"
                and prefix_matches
                and left.startswith(expected_prefix)
                and decoded_lookup is not None
                and decoded_secret is not None
            )
            if decoded_lookup is not None:
                lookup = decoded_lookup
            if decoded_secret is not None:
                secret = decoded_secret
            if valid:
                token_id = left
        digest = self._digest(expected_purpose, lookup, secret)
        if not valid:
            return None
        return PurposeTokenProof(token_id=token_id, digest=digest, purpose=expected_purpose)

    def __repr__(self) -> str:
        """Return a redacted representation omitting the HMAC pepper."""
        return "PurposeTokenCodec(pepper=<redacted>)"

    def _read_entropy(self, length: int) -> bytes:
        try:
            value = self._entropy(length)
        except Exception:
            _logger.exception("Purpose token entropy source failed")
            raise PurposeTokenGenerationError from None
        if type(value) is not bytes or len(value) != length:
            raise PurposeTokenGenerationError
        return value

    def _digest(self, purpose: TokenPurpose, lookup: bytes, secret: bytes) -> bytes:
        payload = _PURPOSE_TOKEN_DOMAIN + purpose.value.encode("ascii") + b"\x00" + lookup + secret
        return hmac.digest(self._pepper, payload, hashlib.sha256)


@runtime_checkable
class AccountLookup(Protocol):
    """Protocol resolving minimal local account projections by normalized identifier or account ID."""

    async def find_for_login(self, normalized_identifier: str) -> LocalAccountState[Any] | None:
        """Find an account by its already-normalized identifier."""
        ...

    async def get_by_id(self, account_id: str) -> LocalAccountState[Any] | None:
        """Resolve an account by its stable account identifier."""
        ...


@runtime_checkable
class RegistrationStore(Protocol):
    """Protocol creating an account and consuming any invitation atomically."""

    async def register(
        self,
        *,
        normalized_identifier: str,
        password_hash: str,
        display_name: str | None = None,
        invitation_proof: PurposeTokenProof | None = None,
        verification: PurposeTokenDelivery | None = None,
        verified: bool = False,
        now: datetime,
        event: SecurityEvent,
    ) -> RegistrationOutcome:
        """Atomically create an account, consume any invitation, and store any verification issue."""
        ...


@runtime_checkable
class VerificationTokenStore(Protocol):
    """Protocol issuing and atomically consuming account verification tokens."""

    async def issue_verification_token(
        self,
        issue: TokenIssue,
        *,
        notification: NotificationCommand,
        event: SecurityEvent,
        now: datetime,
    ) -> None:
        """Persist a digest-only verification token and its notification."""
        ...

    async def consume_verification_token(
        self,
        proof: PurposeTokenProof,
        *,
        now: datetime,
        event: SecurityEvent,
    ) -> VerificationOutcome:
        """Atomically verify and consume one verification token, marking the account verified."""
        ...


@runtime_checkable
class RecoveryTokenStore(Protocol):
    """Protocol issuing recovery tokens and atomically resetting passwords with epoch bumps."""

    async def issue_recovery_token(
        self,
        issue: TokenIssue,
        *,
        notification: NotificationCommand,
        event: SecurityEvent,
        now: datetime,
    ) -> None:
        """Persist a digest-only recovery token bound to the account's current security epoch."""
        ...

    async def consume_recovery_token_and_reset_password(
        self,
        proof: PurposeTokenProof,
        *,
        password_hash: str,
        now: datetime,
        event: SecurityEvent,
    ) -> PasswordResetOutcome:
        """Atomically consume a recovery token, replace the password hash, and bump security epoch."""
        ...


@runtime_checkable
class PasswordCredentialStore(Protocol):
    """Protocol reading and atomically replacing password credentials and security epochs."""

    async def get_password_state(self, account_id: str) -> PasswordCredentialState | None:
        """Load the current password hash, eligibility flags, and security epoch."""
        ...

    async def compare_and_replace_password(
        self,
        account_id: str,
        expected_hash: str,
        password_hash: str,
        *,
        event: SecurityEvent,
    ) -> bool:
        """Replace ``password_hash`` only when ``expected_hash`` still matches the stored hash."""
        ...

    async def replace_password_and_bump_epoch(
        self,
        account_id: str,
        password_hash: str,
        *,
        expected_epoch: int,
        event: SecurityEvent,
    ) -> PasswordChangeOutcome:
        """Atomically replace ``password_hash`` and increment the account security epoch."""
        ...


@runtime_checkable
class LoginMethodStore(Protocol):
    """Protocol managing active login methods with final-method lockout protection."""

    async def list_methods(self, account_id: str) -> tuple[LoginMethod, ...]:
        """Return all currently viable login methods for ``account_id``."""
        ...

    async def register_login_method(
        self,
        account_id: str,
        method: LoginMethod,
        *,
        event: SecurityEvent,
    ) -> None:
        """Register one viable login method alongside its audit event."""
        ...

    async def revoke_login_method(
        self,
        account_id: str,
        method_id: str,
        *,
        require_remaining: bool = True,
        event: SecurityEvent,
    ) -> RevokeLoginMethodOutcome:
        """Revoke ``method_id``, optionally refusing removal of the account's final viable method."""
        ...


class MemoryPurposeTokenStore:
    """Thread-safe in-memory reference store for invitation, verification, and recovery purpose tokens."""

    __slots__ = ("_accounts", "_events", "_lock", "_outbox", "_tokens")

    def __init__(self, *, accounts: MemoryAccountStore | None = None) -> None:
        """Initialize an empty purpose-token store optionally linked to a ``MemoryAccountStore``."""
        self._lock: threading.RLock = accounts._lock if accounts is not None else threading.RLock()
        self._tokens: dict[str, _StoredPurposeToken] = {}
        self._outbox: list[NotificationCommand] = []
        self._events: list[SecurityEvent] = []
        self._accounts = accounts

    @property
    def outbox(self) -> tuple[NotificationCommand, ...]:
        """Snapshot of recorded outbound notifications in issue order."""
        with self._lock:
            return tuple(self._outbox)

    @property
    def events(self) -> tuple[SecurityEvent, ...]:
        """Snapshot of recorded durable security events."""
        with self._lock:
            return tuple(self._events)

    def clear_outbox(self) -> None:
        """Discard recorded notifications from the in-memory outbox."""
        with self._lock:
            self._outbox.clear()

    def store_invitation(
        self,
        issue: PendingTokenIssue | TokenIssue,
        *,
        notification: NotificationCommand | None = None,
    ) -> None:
        """Record an invitation token issue for subsequent invitation-only registration."""
        if issue.purpose is not TokenPurpose.INVITATION:
            msg = "store_invitation requires a TokenPurpose.INVITATION issue"
            raise ValueError(msg)
        with self._lock:
            self._tokens[issue.token_id] = _StoredPurposeToken(
                token_id=issue.token_id,
                digest=issue.digest,
                purpose=issue.purpose,
                expires_at=issue.expires_at,
                maximum_attempts=issue.maximum_attempts,
                account_id=issue.account_id if isinstance(issue, TokenIssue) else None,
                issued_security_epoch=None,
            )
            if notification is not None:
                self._outbox.append(notification)

    def verify_invitation_sync(self, proof: PurposeTokenProof, *, now: datetime) -> bool:
        """Synchronously check whether an invitation proof is valid without consuming it."""
        current = _aware_utc(now)
        with self._lock:
            record = self._tokens.get(proof.token_id)
            if record is None or record.purpose is not TokenPurpose.INVITATION:
                return False
            if record.consumed or record.expires_at <= current or record.attempts >= record.maximum_attempts:
                return False
            if not hmac.compare_digest(record.digest, proof.digest):
                record.attempts += 1
                return False
            return True

    def consume_invitation_sync(self, proof: PurposeTokenProof, *, now: datetime) -> bool:
        """Synchronously verify and consume an invitation token inside an atomic lock."""
        current = _aware_utc(now)
        with self._lock:
            record = self._tokens.get(proof.token_id)
            if record is None or record.purpose is not TokenPurpose.INVITATION:
                return False
            if record.consumed or record.expires_at <= current or record.attempts >= record.maximum_attempts:
                return False
            record.attempts += 1
            if not hmac.compare_digest(record.digest, proof.digest):
                return False
            record.consumed = True
            return True

    async def issue_verification_token(
        self,
        issue: TokenIssue,
        *,
        notification: NotificationCommand,
        event: SecurityEvent,
        now: datetime,
    ) -> None:
        """Persist a digest-only verification token and append its notification to ``outbox``."""
        _ = _aware_utc(now)
        if issue.purpose is not TokenPurpose.VERIFICATION:
            msg = "issue_verification_token requires a TokenPurpose.VERIFICATION issue"
            raise ValueError(msg)
        with self._lock:
            self._tokens[issue.token_id] = _StoredPurposeToken(
                token_id=issue.token_id,
                digest=issue.digest,
                purpose=issue.purpose,
                expires_at=issue.expires_at,
                maximum_attempts=issue.maximum_attempts,
                account_id=issue.account_id,
                issued_security_epoch=None,
            )
            self._outbox.append(notification)
            self._events.append(event)

    async def consume_verification_token(
        self,
        proof: PurposeTokenProof,
        *,
        now: datetime,
        event: SecurityEvent,
    ) -> VerificationOutcome:
        """Atomically verify and consume one verification token."""
        current = _aware_utc(now)
        with self._lock:
            record = self._tokens.get(proof.token_id)
            if record is None or record.purpose is not TokenPurpose.VERIFICATION or record.account_id is None:
                return VerificationOutcome(VerificationStatus.INVALID)
            if record.consumed:
                return VerificationOutcome(VerificationStatus.USED)
            if record.expires_at <= current:
                return VerificationOutcome(VerificationStatus.EXPIRED)
            if record.attempts >= record.maximum_attempts:
                return VerificationOutcome(VerificationStatus.INVALID)
            record.attempts += 1
            if not hmac.compare_digest(record.digest, proof.digest):
                return VerificationOutcome(VerificationStatus.INVALID)
            record.consumed = True
            account_id = record.account_id
            self._events.append(event)
            security_epoch = 0
            if self._accounts is not None:
                marked = self._accounts.mark_verified_sync(account_id)
                if marked is None:
                    return VerificationOutcome(VerificationStatus.INVALID)
                security_epoch = marked.security_epoch
        return VerificationOutcome(
            VerificationStatus.CONSUMED,
            account_id=account_id,
            security_epoch=security_epoch,
        )

    async def issue_recovery_token(
        self,
        issue: TokenIssue,
        *,
        notification: NotificationCommand,
        event: SecurityEvent,
        now: datetime,
    ) -> None:
        """Persist a digest-only recovery token bound to its account's security epoch."""
        _ = _aware_utc(now)
        if issue.purpose is not TokenPurpose.RECOVERY:
            msg = "issue_recovery_token requires a TokenPurpose.RECOVERY issue"
            raise ValueError(msg)
        with self._lock:
            self._tokens[issue.token_id] = _StoredPurposeToken(
                token_id=issue.token_id,
                digest=issue.digest,
                purpose=issue.purpose,
                expires_at=issue.expires_at,
                maximum_attempts=issue.maximum_attempts,
                account_id=issue.account_id,
                issued_security_epoch=issue.issued_security_epoch,
            )
            self._outbox.append(notification)
            self._events.append(event)

    async def consume_recovery_token_and_reset_password(
        self,
        proof: PurposeTokenProof,
        *,
        password_hash: str,
        now: datetime,
        event: SecurityEvent,
    ) -> PasswordResetOutcome:
        """Atomically validate a recovery token and reset the linked account's password and epoch."""
        current = _aware_utc(now)
        with self._lock:
            record = self._tokens.get(proof.token_id)
            if record is None or record.purpose is not TokenPurpose.RECOVERY or record.account_id is None:
                return PasswordResetOutcome(PasswordResetStatus.INVALID)
            if record.consumed:
                return PasswordResetOutcome(PasswordResetStatus.USED)
            if record.expires_at <= current:
                return PasswordResetOutcome(PasswordResetStatus.EXPIRED)
            if record.attempts >= record.maximum_attempts:
                return PasswordResetOutcome(PasswordResetStatus.INVALID)
            record.attempts += 1
            if not hmac.compare_digest(record.digest, proof.digest):
                return PasswordResetOutcome(PasswordResetStatus.INVALID)
            account_id = record.account_id
            issued_epoch = record.issued_security_epoch
            if self._accounts is not None:
                if issued_epoch is None:
                    return PasswordResetOutcome(PasswordResetStatus.INVALID)
                change_outcome = self._accounts.replace_password_sync(
                    account_id,
                    password_hash,
                    expected_epoch=issued_epoch,
                    event=event,
                )
                if change_outcome.status is PasswordChangeStatus.CONFLICT:
                    return PasswordResetOutcome(PasswordResetStatus.CONFLICT)
                if change_outcome.status is PasswordChangeStatus.EPOCH_EXHAUSTED:
                    return PasswordResetOutcome(PasswordResetStatus.EPOCH_EXHAUSTED)
                if change_outcome.status is not PasswordChangeStatus.CHANGED or change_outcome.security_epoch is None:
                    return PasswordResetOutcome(PasswordResetStatus.INVALID)
                record.consumed = True
                self._events.append(event)
                return PasswordResetOutcome(
                    PasswordResetStatus.RESET,
                    account_id=account_id,
                    security_epoch=change_outcome.security_epoch,
                )
            record.consumed = True
            self._events.append(event)
            next_epoch = (issued_epoch or 0) + 1
            return PasswordResetOutcome(
                PasswordResetStatus.RESET,
                account_id=account_id,
                security_epoch=next_epoch,
            )


class MemoryAccountStore:
    """Thread-safe in-memory reference store implementing all local-account store protocols."""

    __slots__ = (
        "_accounts_by_id",
        "_events",
        "_id_by_identifier",
        "_lock",
        "_methods",
        "_passwords",
        "_tokens",
    )

    def __init__(self, *, token_store: MemoryPurposeTokenStore | None = None) -> None:
        """Initialize an empty in-memory account, credential, method, epoch, and purpose-token store."""
        self._lock: threading.RLock = token_store._lock if token_store is not None else threading.RLock()
        self._accounts_by_id: dict[str, LocalAccountState[Any]] = {}
        self._id_by_identifier: dict[str, str] = {}
        self._passwords: dict[str, str] = {}
        self._methods: dict[str, dict[str, LoginMethod]] = {}
        self._events: list[SecurityEvent] = []
        self._tokens = token_store if token_store is not None else MemoryPurposeTokenStore(accounts=self)
        if self._tokens._accounts is None:
            self._tokens._accounts = self

    @property
    def token_store(self) -> MemoryPurposeTokenStore:
        """Paired ``MemoryPurposeTokenStore`` holding verification, recovery, and invitation digests."""
        return self._tokens

    @property
    def outbox(self) -> tuple[NotificationCommand, ...]:
        """Snapshot of queued outbound notifications recorded by the token store."""
        return self._tokens.outbox

    @property
    def events(self) -> tuple[SecurityEvent, ...]:
        """Snapshot of durable security events recorded on mutations."""
        with self._lock:
            return tuple(self._events)

    def add_invitation(
        self,
        issue: PendingTokenIssue | TokenIssue,
        *,
        notification: NotificationCommand | None = None,
    ) -> None:
        """Register an invitation issue accepted by ``RegistrationMode.INVITATION_ONLY``."""
        self._tokens.store_invitation(issue, notification=notification)

    def add_account(
        self,
        *,
        identifier: str,
        password_hash: str,
        account_id: str | None = None,
        display_name: str | None = None,
        active: bool = True,
        verified: bool = True,
        security_epoch: int = 0,
        user: Any = None,
        created_at: datetime | None = None,
    ) -> LocalAccountState[Any]:
        """Synchronously seed one account and its initial password login method."""
        normalized = normalize_identifier(identifier)
        resolved_id = account_id if account_id is not None else f"acc_{uuid.uuid4().hex}"
        state = LocalAccountState(
            account_id=resolved_id,
            normalized_identifier=normalized,
            display_name=display_name,
            active=active,
            verified=verified,
            security_epoch=security_epoch,
            user=user,
        )
        now = _aware_utc(created_at) if created_at is not None else _utc_now()
        with self._lock:
            if normalized in self._id_by_identifier or resolved_id in self._accounts_by_id:
                msg = f"Account already exists for {normalized!r}"
                raise ValueError(msg)
            self._accounts_by_id[resolved_id] = state
            self._id_by_identifier[normalized] = resolved_id
            self._passwords[resolved_id] = password_hash
            self._methods[resolved_id] = {
                "password": LoginMethod(method_id="password", kind="password", created_at=now)
            }
        return state

    def set_active(self, account_id: str, *, active: bool) -> LocalAccountState[Any] | None:
        """Update an account's ``active`` flag and return the new projection."""
        with self._lock:
            current = self._accounts_by_id.get(account_id)
            if current is None:
                return None
            updated = msgspec.structs.replace(current, active=active)
            self._accounts_by_id[account_id] = updated
            return updated

    def mark_verified_sync(self, account_id: str) -> LocalAccountState[Any] | None:
        """Mark ``account_id`` verified synchronously and return the updated projection."""
        with self._lock:
            current = self._accounts_by_id.get(account_id)
            if current is None or not current.active:
                return None
            updated = msgspec.structs.replace(current, verified=True)
            self._accounts_by_id[account_id] = updated
            return updated

    def replace_password_sync(
        self,
        account_id: str,
        password_hash: str,
        *,
        expected_epoch: int,
        event: SecurityEvent,
    ) -> PasswordChangeOutcome:
        """Atomically replace an account password and bump its security epoch synchronously."""
        with self._lock:
            current = self._accounts_by_id.get(account_id)
            if current is None:
                return PasswordChangeOutcome(PasswordChangeStatus.NOT_FOUND)
            if current.security_epoch != expected_epoch:
                return PasswordChangeOutcome(PasswordChangeStatus.CONFLICT)
            if current.security_epoch >= _MAX_SECURITY_EPOCH:
                return PasswordChangeOutcome(PasswordChangeStatus.EPOCH_EXHAUSTED)
            next_epoch = current.security_epoch + 1
            updated = msgspec.structs.replace(current, security_epoch=next_epoch)
            self._accounts_by_id[account_id] = updated
            self._passwords[account_id] = password_hash
            self._events.append(event)
            return PasswordChangeOutcome(PasswordChangeStatus.CHANGED, security_epoch=next_epoch)

    async def find_for_login(self, normalized_identifier: str) -> LocalAccountState[Any] | None:
        """Look up an account by its normalized identifier."""
        with self._lock:
            account_id = self._id_by_identifier.get(normalized_identifier)
            if account_id is None:
                return None
            return self._accounts_by_id.get(account_id)

    async def get_by_id(self, account_id: str) -> LocalAccountState[Any] | None:
        """Look up an account by its stable account identifier."""
        with self._lock:
            return self._accounts_by_id.get(account_id)

    async def current_epoch(self, subject: str) -> int:
        """Return the current authoritative security epoch for ``subject``."""
        with self._lock:
            account = self._accounts_by_id.get(subject)
            return account.security_epoch if account is not None else 0

    async def bump_epoch(self, subject: str) -> int:
        """Increment and return the security epoch for ``subject``."""
        with self._lock:
            account = self._accounts_by_id.get(subject)
            if account is None:
                msg = f"Unknown account {subject!r}"
                raise ValueError(msg)
            if account.security_epoch >= _MAX_SECURITY_EPOCH:
                msg = f"Security epoch exhausted for {subject!r}"
                raise ValueError(msg)
            next_epoch = account.security_epoch + 1
            self._accounts_by_id[subject] = msgspec.structs.replace(account, security_epoch=next_epoch)
            return next_epoch

    async def register(
        self,
        *,
        normalized_identifier: str,
        password_hash: str,
        display_name: str | None = None,
        invitation_proof: PurposeTokenProof | None = None,
        verification: PurposeTokenDelivery | None = None,
        verified: bool = False,
        now: datetime,
        event: SecurityEvent,
    ) -> RegistrationOutcome:
        """Atomically consume any invitation, create the account, and store any verification token."""
        occurred_at = _aware_utc(now)
        with self._lock:
            if invitation_proof is not None and not self._tokens.verify_invitation_sync(
                invitation_proof, now=occurred_at
            ):
                return RegistrationOutcome(RegistrationStatus.INVALID_INVITATION)
            if normalized_identifier in self._id_by_identifier:
                return RegistrationOutcome(RegistrationStatus.DUPLICATE)
            if invitation_proof is not None and not self._tokens.consume_invitation_sync(
                invitation_proof, now=occurred_at
            ):
                return RegistrationOutcome(RegistrationStatus.INVALID_INVITATION)
            account_id = f"acc_{uuid.uuid4().hex}"
            account = LocalAccountState(
                account_id=account_id,
                normalized_identifier=normalized_identifier,
                display_name=display_name,
                active=True,
                verified=verified,
                security_epoch=0,
            )
            self._accounts_by_id[account_id] = account
            self._id_by_identifier[normalized_identifier] = account_id
            self._passwords[account_id] = password_hash
            self._methods[account_id] = {
                "password": LoginMethod(method_id="password", kind="password", created_at=occurred_at)
            }
            self._events.append(event)
        if verification is not None:
            issue, notification = verification.bind(account_id)
            await self._tokens.issue_verification_token(
                issue,
                notification=notification,
                event=event,
                now=occurred_at,
            )
        return RegistrationOutcome(RegistrationStatus.CREATED, account=account)

    async def issue_verification_token(
        self,
        issue: TokenIssue,
        *,
        notification: NotificationCommand,
        event: SecurityEvent,
        now: datetime,
    ) -> None:
        """Delegate verification token storage to the paired ``MemoryPurposeTokenStore``."""
        await self._tokens.issue_verification_token(issue, notification=notification, event=event, now=now)

    async def consume_verification_token(
        self,
        proof: PurposeTokenProof,
        *,
        now: datetime,
        event: SecurityEvent,
    ) -> VerificationOutcome:
        """Delegate verification token consumption to the paired ``MemoryPurposeTokenStore``."""
        return await self._tokens.consume_verification_token(proof, now=now, event=event)

    async def issue_recovery_token(
        self,
        issue: TokenIssue,
        *,
        notification: NotificationCommand,
        event: SecurityEvent,
        now: datetime,
    ) -> None:
        """Delegate recovery token storage to the paired ``MemoryPurposeTokenStore``."""
        await self._tokens.issue_recovery_token(issue, notification=notification, event=event, now=now)

    async def consume_recovery_token_and_reset_password(
        self,
        proof: PurposeTokenProof,
        *,
        password_hash: str,
        now: datetime,
        event: SecurityEvent,
    ) -> PasswordResetOutcome:
        """Delegate recovery token consumption and atomic password reset to the paired token store."""
        return await self._tokens.consume_recovery_token_and_reset_password(
            proof,
            password_hash=password_hash,
            now=now,
            event=event,
        )

    async def get_password_state(self, account_id: str) -> PasswordCredentialState | None:
        """Load the current password hash, eligibility flags, and epoch for ``account_id``."""
        with self._lock:
            account = self._accounts_by_id.get(account_id)
            password_hash = self._passwords.get(account_id)
            if account is None or password_hash is None:
                return None
            return PasswordCredentialState(
                password_hash=password_hash,
                security_epoch=account.security_epoch,
                active=account.active,
                verified=account.verified,
            )

    async def compare_and_replace_password(
        self,
        account_id: str,
        expected_hash: str,
        password_hash: str,
        *,
        event: SecurityEvent,
    ) -> bool:
        """Replace ``password_hash`` only if ``expected_hash`` still matches the stored value."""
        with self._lock:
            current = self._passwords.get(account_id)
            if current is None:
                return False
            try:
                matches = hmac.compare_digest(current.encode("utf-8"), expected_hash.encode("utf-8"))
            except UnicodeEncodeError:
                return False
            if not matches:
                return False
            self._passwords[account_id] = password_hash
            self._events.append(event)
            return True

    async def replace_password_and_bump_epoch(
        self,
        account_id: str,
        password_hash: str,
        *,
        expected_epoch: int,
        event: SecurityEvent,
    ) -> PasswordChangeOutcome:
        """Atomically replace the password hash and bump ``security_epoch``."""
        return self.replace_password_sync(
            account_id,
            password_hash,
            expected_epoch=expected_epoch,
            event=event,
        )

    async def list_methods(self, account_id: str) -> tuple[LoginMethod, ...]:
        """Return every active login method currently registered for ``account_id``."""
        with self._lock:
            methods = self._methods.get(account_id)
            if not methods:
                return ()
            return tuple(methods.values())

    async def register_login_method(
        self,
        account_id: str,
        method: LoginMethod,
        *,
        event: SecurityEvent,
    ) -> None:
        """Register ``method`` on ``account_id`` and record ``event``."""
        with self._lock:
            if account_id not in self._accounts_by_id:
                msg = f"Unknown account {account_id!r}"
                raise ValueError(msg)
            self._methods.setdefault(account_id, {})[method.method_id] = method
            self._events.append(event)

    async def revoke_login_method(
        self,
        account_id: str,
        method_id: str,
        *,
        require_remaining: bool = True,
        event: SecurityEvent,
    ) -> RevokeLoginMethodOutcome:
        """Revoke ``method_id`` while optionally preventing removal of the final viable method."""
        with self._lock:
            methods = self._methods.get(account_id)
            if methods is None or method_id not in methods:
                return RevokeLoginMethodOutcome(RevokeLoginMethodStatus.NOT_FOUND)
            if require_remaining and len(methods) <= 1:
                return RevokeLoginMethodOutcome(RevokeLoginMethodStatus.FINAL_METHOD)
            del methods[method_id]
            self._events.append(event)
            return RevokeLoginMethodOutcome(RevokeLoginMethodStatus.REVOKED)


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
        self._clock: Callable[[], datetime] = clock or _utc_now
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
            occurred_at = _aware_utc(self._clock() if now is None else now)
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
        if not _is_strict_text(normalized):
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
        self._clock: Callable[[], datetime] = clock or _utc_now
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
            occurred_at = _aware_utc(self._clock() if now is None else now)
            normalized = self._normalizer(identifier)
        except (TypeError, UnicodeError, ValueError):
            return LifecycleAccepted()
        if not _is_strict_text(normalized):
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
            occurred_at = _aware_utc(self._clock() if now is None else now)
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
        self._clock: Callable[[], datetime] = clock or _utc_now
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
            occurred_at = _aware_utc(self._clock() if now is None else now)
            normalized = self._normalizer(identifier)
        except (TypeError, UnicodeError, ValueError):
            return LifecycleAccepted()
        if not _is_strict_text(normalized):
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
            occurred_at = _aware_utc(self._clock() if now is None else now)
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
        self._clock: Callable[[], datetime] = clock or _utc_now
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
            occurred_at = _aware_utc(self._clock() if now is None else now)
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
            occurred_at = _aware_utc(self._clock() if now is None else now)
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
        if not _is_strict_text(account_id) or not _valid_security_epoch(expected_epoch):
            return LifecycleRejected()
        if expected_epoch >= _MAX_SECURITY_EPOCH:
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


_ASCII_CONTROL_LIMIT = 32
_ASCII_DELETE = 127
_LOOPBACK_HOSTS: frozenset[str] = frozenset({"localhost", "127.0.0.1", "::1"})
_DIGEST_BYTES = 32
_LOOKUP_BYTES = 12
_SECRET_BYTES = 32
_MINIMUM_PEPPER_BYTES = 32
_MAXIMUM_TOKEN_ATTEMPTS = 100
_MAXIMUM_PASSWORD_BYTES = 1024
_MAXIMUM_CONTEXT_TEXT = 512
_MAX_SECURITY_EPOCH = 9_223_372_036_854_775_807
_PURPOSE_TOKEN_DOMAIN = b"vertebra:purpose-token:v1\x00"
_DUMMY_LOOKUP = b"\x00" * _LOOKUP_BYTES
_DUMMY_SECRET = b"\x00" * _SECRET_BYTES
_BASE64URL_CHARS = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_")
_DEFAULT_NOTIFICATION_SUBJECTS: dict[str, str] = {
    "local.verify": "Verify your account",
    "local.recovery": "Reset your password",
    "local.invitation": "You have been invited",
}
_logger = logging.getLogger(__name__)


class _StoredPurposeToken:
    """Mutable internal storage slot for one in-memory purpose token."""

    __slots__ = (
        "account_id",
        "attempts",
        "consumed",
        "digest",
        "expires_at",
        "issued_security_epoch",
        "maximum_attempts",
        "purpose",
        "token_id",
    )

    def __init__(
        self,
        *,
        token_id: str,
        digest: bytes,
        purpose: TokenPurpose,
        expires_at: datetime,
        maximum_attempts: int,
        account_id: str | None,
        issued_security_epoch: int | None,
    ) -> None:
        self.token_id = token_id
        self.digest = digest
        self.purpose = purpose
        self.expires_at = expires_at
        self.maximum_attempts = maximum_attempts
        self.account_id = account_id
        self.issued_security_epoch = issued_security_epoch
        self.attempts = 0
        self.consumed = False


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _new_event_id() -> str:
    return uuid.uuid4().hex


def _aware_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        msg = "Timestamp must be timezone-aware"
        raise ValueError(msg)
    return value.astimezone(UTC)


def _is_strict_text(value: object) -> bool:
    return (
        type(value) is str
        and bool(value)
        and value == value.strip()
        and all(ord(ch) >= _ASCII_CONTROL_LIMIT and ord(ch) != _ASCII_DELETE for ch in value)
    )


def _is_strict_context_text(value: object) -> bool:
    return _is_strict_text(value) and len(cast("str", value)) <= _MAXIMUM_CONTEXT_TEXT


def _valid_security_epoch(value: object) -> bool:
    return type(value) is int and 0 <= value <= _MAX_SECURITY_EPOCH


def _encode_b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _decode_b64url(value: str, *, expected_bytes: int) -> bytes | None:
    if not value or any(ch not in _BASE64URL_CHARS for ch in value):
        return None
    try:
        raw = value.encode("ascii")
        decoded = base64.urlsafe_b64decode(raw + b"=" * (-len(raw) % 4))
    except (binascii.Error, UnicodeError, ValueError):
        return None
    if len(decoded) != expected_bytes or _encode_b64url(decoded) != value:
        return None
    return decoded


def _valid_token_id(token_id: object, *, purpose: TokenPurpose) -> bool:
    if type(token_id) is not str:
        return False
    prefix = f"{purpose.value}_"
    if not token_id.startswith(prefix):
        return False
    segment = token_id[len(prefix) :]
    return _decode_b64url(segment, expected_bytes=_LOOKUP_BYTES) is not None


def _validate_token_issue_fields(issue: PendingTokenIssue | TokenIssue) -> None:
    if (
        type(issue.purpose) is not TokenPurpose
        or not _valid_token_id(issue.token_id, purpose=issue.purpose)
        or type(issue.digest) is not bytes
        or len(issue.digest) != _DIGEST_BYTES
        or type(issue.maximum_attempts) is not int
        or not 1 <= issue.maximum_attempts <= _MAXIMUM_TOKEN_ATTEMPTS
    ):
        msg = "Invalid purpose token issue material"
        raise ValueError(msg)


def _approved_return_url(value: object) -> bool:
    if not _is_strict_text(value):
        return False
    text = cast("str", value)
    if "\\" in text or any(ch.isspace() for ch in text):
        return False
    try:
        parsed = urlsplit(text)
        hostname = parsed.hostname
        _ = parsed.port
    except ValueError:
        return False
    if (
        not parsed.netloc
        or not hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.fragment
    ):
        return False
    if parsed.scheme == "https":
        return True
    return parsed.scheme == "http" and hostname in _LOOPBACK_HOSTS


def _append_token_query(base_url: str, token: str) -> str:
    parsed = urlsplit(base_url)
    encoded_param = urlencode({"token": token})
    query = f"{parsed.query}&{encoded_param}" if parsed.query else encoded_param
    return urlunsplit((parsed.scheme, parsed.netloc, parsed.path, query, ""))


async def _hash_password(hasher: PasswordHasher, password: str) -> str:
    ahash = getattr(hasher, "ahash", None)
    if callable(ahash):
        async_result: Any = ahash(password)
        if inspect.isawaitable(async_result):
            return cast("str", await async_result)
        return cast("str", async_result)
    sync_result: Any = await anyio.to_thread.run_sync(hasher.hash, password)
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
