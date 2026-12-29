"""Local account state, password policies, and lifecycle outcomes."""

import hmac
import unicodedata
from collections.abc import Callable
from datetime import datetime, timedelta
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Generic, Protocol, runtime_checkable

import msgspec

from vertebra.framework.security.revocation import (
    _aware_utc as aware_utc,
)
from vertebra.framework.security.revocation import (
    _is_strict_text as is_strict_text,
)
from vertebra.framework.security.revocation import (
    _valid_security_epoch as valid_security_epoch,
)
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from typing_extensions import TypeVar as _TypeVar

    UserT = _TypeVar("UserT", default=Any)

__all__ = (
    "DEFAULT_REAUTHENTICATION_TTL",
    "DEFAULT_TOKEN_ATTEMPTS",
    "InvalidInvitation",
    "LifecycleAccepted",
    "LifecycleRejected",
    "LocalAccountState",
    "LoginMethod",
    "PasswordChangeOutcome",
    "PasswordChangeStatus",
    "PasswordCredentialState",
    "PasswordHasher",
    "PasswordHashingUnavailableError",
    "PasswordPolicy",
    "PasswordPolicyDecision",
    "PasswordPolicyViolation",
    "PasswordReauthenticationProof",
    "PasswordResetOutcome",
    "PasswordResetStatus",
    "PasswordVerificationResult",
    "PurposeTokenGenerationError",
    "RegistrationMode",
    "RegistrationOutcome",
    "RegistrationStatus",
    "RevokeLoginMethodOutcome",
    "RevokeLoginMethodStatus",
    "TokenPurpose",
    "VerificationOutcome",
    "VerificationStatus",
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


class PasswordPolicy(msgspec.Struct, frozen=True):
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


class _LocalAccountStateBase(msgspec.Struct, frozen=True, kw_only=True):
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
            not is_strict_text(self.account_id)
            or not is_strict_text(self.normalized_identifier)
            or not valid_security_epoch(self.security_epoch)
        ):
            msg = "LocalAccountState requires valid identifiers and security epoch"
            raise ValueError(msg)


if TYPE_CHECKING:

    class LocalAccountState(_LocalAccountStateBase, Generic[UserT], frozen=True, kw_only=True):
        """Application-owned account projection used across authentication and lifecycle services."""

        user: UserT | None = None

else:

    class LocalAccountState[UserT](_LocalAccountStateBase, frozen=True, kw_only=True):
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
        if not is_strict_text(self.method_id) or not is_strict_text(self.kind):
            msg = "LoginMethod requires non-empty method_id and kind"
            raise ValueError(msg)
        utc_created = aware_utc(self.created_at)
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
        if not is_strict_text(self.password_hash) or not valid_security_epoch(self.security_epoch):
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
        auth_utc = aware_utc(self.authenticated_at)
        exp_utc = aware_utc(self.expires_at)
        if (
            not is_strict_text(self.account_id)
            or not valid_security_epoch(self.security_epoch)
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
        if consumed and (not is_strict_text(self.account_id) or not valid_security_epoch(self.security_epoch)):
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
        if reset and (not is_strict_text(self.account_id) or not valid_security_epoch(self.security_epoch)):
            msg = "Reset password outcome carries invalid account_id or security_epoch"
            raise ValueError(msg)


class PasswordChangeOutcome(msgspec.Struct, frozen=True, gc=False):
    """Atomic password replacement and epoch-bump result."""

    status: PasswordChangeStatus
    security_epoch: int | None = None

    def __post_init__(self) -> None:
        """Require a valid security epoch if and only if status is CHANGED."""
        changed = self.status is PasswordChangeStatus.CHANGED
        if changed != (self.security_epoch is not None) or (changed and not valid_security_epoch(self.security_epoch)):
            msg = "Changed password outcomes require exactly one valid security_epoch"
            raise ValueError(msg)


class RevokeLoginMethodOutcome(msgspec.Struct, frozen=True, gc=False):
    """Atomic login-method revocation result."""

    status: RevokeLoginMethodStatus


_MAXIMUM_PASSWORD_BYTES = 1024
