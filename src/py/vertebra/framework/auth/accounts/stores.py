"""Store contracts for atomic account lifecycle operations."""

from datetime import datetime
from typing import Any, Protocol, runtime_checkable

from vertebra.framework.auth.accounts.models import (
    LocalAccountState,
    LoginMethod,
    PasswordChangeOutcome,
    PasswordCredentialState,
    PasswordResetOutcome,
    RegistrationOutcome,
    RevokeLoginMethodOutcome,
    VerificationOutcome,
)
from vertebra.framework.auth.accounts.tokens import (
    NotificationCommand,
    PurposeTokenDelivery,
    PurposeTokenProof,
    TokenIssue,
)
from vertebra.framework.security.events import SecurityEvent

__all__ = (
    "AccountLookup",
    "LoginMethodStore",
    "PasswordCredentialStore",
    "RecoveryTokenStore",
    "RegistrationStore",
    "VerificationTokenStore",
)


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
