"""Provider accounts, link proofs, and revocation outcomes."""

import hashlib
from datetime import datetime
from enum import StrEnum
from typing import Final, Literal

import msgspec

from vertebra.framework.auth.oauth import InvalidProviderGrantError
from vertebra.framework.security.crypto import ProtectedSecret
from vertebra.framework.security.revocation import (
    _aware_utc as aware_utc,
)
from vertebra.framework.security.revocation import (
    _is_strict_text as is_strict_text,
)
from vertebra.framework.security.revocation import (
    _valid_security_epoch as valid_security_epoch,
)

__all__ = (
    "LINK_PURPOSES",
    "AccountLinkError",
    "InvalidProviderGrantError",
    "LinkedProviderAccount",
    "OAuthAccountError",
    "OAuthLinkProof",
    "OAuthLinkPurpose",
    "OAuthLoginOutcome",
    "OAuthRevocationFailure",
    "UnlinkOutcome",
    "UnlinkStatus",
    "_provider_account_id",
)

type OAuthLinkPurpose = Literal["oauth-link", "oauth-unlink", "oauth-scope-upgrade"]

LINK_PURPOSES: Final[frozenset[str]] = frozenset({"oauth-link", "oauth-unlink", "oauth-scope-upgrade"})


class OAuthAccountError(RuntimeError):
    """Stable secret-free OAuth account lifecycle failure."""

    def __init__(
        self,
        code: str = "oauth_account_denied",
        message: str = "OAuth account operation denied",
    ) -> None:
        """Initialize a secret-free error with a stable machine-readable code."""
        self.code = code
        super().__init__(message)


class AccountLinkError(OAuthAccountError):
    """Reject linking a provider identity already owned by another local account."""

    def __init__(
        self,
        code: str = "oauth_account_already_linked",
        message: str = "OAuth provider identity is already linked to another account",
    ) -> None:
        """Initialize a cross-account link conflict error."""
        super().__init__(code=code, message=message)


class UnlinkStatus(StrEnum):
    """Atomic provider unlink outcomes."""

    UNLINKED = "unlinked"
    NOT_FOUND = "not-found"
    FINAL_METHOD = "final-method"


class LinkedProviderAccount(msgspec.Struct, frozen=True, kw_only=True):
    """One verified external provider identity linked to one application account."""

    provider_account_id: str
    account_id: str
    provider: str
    issuer: str
    subject: str
    linked_at: datetime
    scopes: frozenset[str] = msgspec.field(default_factory=frozenset)
    updated_at: datetime | None = None
    email: str | None = None
    display_name: str | None = None

    def __post_init__(self) -> None:
        """Validate identifiers, scopes, and timezone-aware UTC timestamps."""
        for label, value in (
            ("provider_account_id", self.provider_account_id),
            ("account_id", self.account_id),
            ("provider", self.provider),
            ("issuer", self.issuer),
            ("subject", self.subject),
        ):
            if not is_strict_text(value):
                msg = f"LinkedProviderAccount.{label} must be non-empty strict text"
                raise ValueError(msg)
        if any(not is_strict_text(scope) for scope in self.scopes):
            msg = "LinkedProviderAccount.scopes entries must be non-empty strict text"
            raise ValueError(msg)
        linked_utc = aware_utc(self.linked_at)
        if linked_utc is not self.linked_at:
            msgspec.structs.force_setattr(self, "linked_at", linked_utc)
        if self.updated_at is not None:
            updated_utc = aware_utc(self.updated_at)
            if updated_utc is not self.updated_at:
                msgspec.structs.force_setattr(self, "updated_at", updated_utc)


class OAuthLoginOutcome(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Atomic OAuth login result and first-provisioning indicator."""

    linked: LinkedProviderAccount
    provisioned: bool
    tokens_retained: bool = False


class UnlinkOutcome(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Outcome of one atomic provider unlink and credential removal."""

    status: UnlinkStatus
    provider_account_id: str | None = None
    revocation_failed: bool = False

    def __post_init__(self) -> None:
        """Require a provider account identifier if and only if unlinking succeeded."""
        if (self.status is UnlinkStatus.UNLINKED) != (self.provider_account_id is not None):
            msg = "UnlinkOutcome.provider_account_id must be set if and only if status is UNLINKED"
            raise ValueError(msg)


class OAuthRevocationFailure(msgspec.Struct, frozen=True, kw_only=True):
    """Secret-free upstream revocation retry record retaining encrypted token material."""

    provider_account_id: str
    account_id: str
    provider: str
    provider_subject: str
    failed_token_types: frozenset[str]
    occurred_at: datetime
    protected: ProtectedSecret | None = None
    attempts: int = 1
    last_error: str | None = None

    def __post_init__(self) -> None:
        """Validate identifiers, failed token types, retry attempt count, and UTC timestamp."""
        for label, value in (
            ("provider_account_id", self.provider_account_id),
            ("account_id", self.account_id),
            ("provider", self.provider),
            ("provider_subject", self.provider_subject),
        ):
            if not is_strict_text(value):
                msg = f"OAuthRevocationFailure.{label} must be non-empty strict text"
                raise ValueError(msg)
        if not self.failed_token_types or not self.failed_token_types.issubset(_REVOCABLE_TOKEN_TYPES):
            msg = "OAuthRevocationFailure.failed_token_types must be a non-empty subset of access_token/refresh_token"
            raise ValueError(msg)
        if isinstance(self.attempts, bool) or self.attempts < 1:
            msg = "OAuthRevocationFailure.attempts must be a positive integer"
            raise ValueError(msg)
        occurred_utc = aware_utc(self.occurred_at)
        if occurred_utc is not self.occurred_at:
            msgspec.structs.force_setattr(self, "occurred_at", occurred_utc)

    def __repr__(self) -> str:
        """Return a redacted representation omitting encrypted token payload bytes."""
        return (
            f"OAuthRevocationFailure(provider_account_id={self.provider_account_id!r}, "
            f"account_id={self.account_id!r}, provider={self.provider!r}, "
            f"failed_token_types={sorted(self.failed_token_types)!r}, "
            f"attempts={self.attempts}, occurred_at={self.occurred_at!r})"
        )


class OAuthLinkProof(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Purpose-bound step-up proof tied to an account identifier and security epoch."""

    account_id: str
    purpose: OAuthLinkPurpose
    security_epoch: int
    consumed: bool = True
    issued_at: datetime | None = None
    expires_at: datetime | None = None
    transaction_account_id: str | None = None
    transaction_security_epoch: int | None = None

    def __post_init__(self) -> None:
        """Validate account binding, allowed link purpose, non-negative epoch, and UTC timestamps."""
        if not is_strict_text(self.account_id):
            msg = "OAuthLinkProof.account_id must be non-empty strict text"
            raise ValueError(msg)
        if not _is_valid_link_purpose(self.purpose):
            msg = f"OAuthLinkProof.purpose must be one of {sorted(LINK_PURPOSES)}"
            raise ValueError(msg)
        if not valid_security_epoch(self.security_epoch):
            msg = "OAuthLinkProof.security_epoch must be a non-negative 64-bit integer"
            raise ValueError(msg)
        if self.transaction_account_id is not None and not is_strict_text(self.transaction_account_id):
            msg = "OAuthLinkProof.transaction_account_id must be non-empty strict text when provided"
            raise ValueError(msg)
        if self.transaction_security_epoch is not None and not valid_security_epoch(self.transaction_security_epoch):
            msg = "OAuthLinkProof.transaction_security_epoch must be a non-negative 64-bit integer"
            raise ValueError(msg)
        if self.issued_at is not None:
            issued_utc = aware_utc(self.issued_at)
            if issued_utc is not self.issued_at:
                msgspec.structs.force_setattr(self, "issued_at", issued_utc)
        if self.expires_at is not None:
            expires_utc = aware_utc(self.expires_at)
            if expires_utc is not self.expires_at:
                msgspec.structs.force_setattr(self, "expires_at", expires_utc)

    def valid_for(
        self,
        purpose: str,
        *,
        account_id: str | None = None,
        expected_epoch: int | None = None,
        now: datetime | None = None,
    ) -> bool:
        """Return True when consumption, purpose, account binding, epoch, and expiry all match."""
        if not self.consumed or self.purpose != purpose or purpose not in LINK_PURPOSES:
            return False
        if self.transaction_account_id is not None and self.transaction_account_id != self.account_id:
            return False
        if self.transaction_security_epoch is not None and self.transaction_security_epoch != self.security_epoch:
            return False
        if account_id is not None and self.account_id != account_id:
            return False
        if expected_epoch is not None and self.security_epoch != expected_epoch:
            return False
        return not (self.expires_at is not None and now is not None and aware_utc(now) >= self.expires_at)


_REVOCABLE_TOKEN_TYPES: Final[frozenset[str]] = frozenset({"access_token", "refresh_token"})


def _is_valid_link_purpose(value: str) -> bool:
    return value in LINK_PURPOSES


def _provider_account_id(provider: str, issuer: str, subject: str) -> str:
    digest = hashlib.sha256(f"{provider}\x00{issuer}\x00{subject}".encode()).hexdigest()
    return f"oauth_{digest}"
