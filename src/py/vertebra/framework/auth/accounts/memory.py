"""In-memory account and purpose-token stores."""

import hmac
import threading
import uuid
from datetime import datetime
from typing import Any

import msgspec

from vertebra.framework.auth._common import MAX_SECURITY_EPOCH, aware_utc, utc_now
from vertebra.framework.auth.accounts.models import (
    LocalAccountState,
    LoginMethod,
    PasswordChangeOutcome,
    PasswordChangeStatus,
    PasswordCredentialState,
    PasswordResetOutcome,
    PasswordResetStatus,
    RegistrationOutcome,
    RegistrationStatus,
    RevokeLoginMethodOutcome,
    RevokeLoginMethodStatus,
    TokenPurpose,
    VerificationOutcome,
    VerificationStatus,
    normalize_identifier,
)
from vertebra.framework.auth.accounts.tokens import (
    NotificationCommand,
    PendingTokenIssue,
    PurposeTokenDelivery,
    PurposeTokenProof,
    TokenIssue,
    _StoredPurposeToken,
)
from vertebra.framework.security.events import SecurityEvent

__all__ = ("MemoryAccountStore", "MemoryPurposeTokenStore")


class MemoryPurposeTokenStore:
    """Thread-safe in-memory reference store for invitation, verification, and recovery purpose tokens."""

    __slots__ = ("_accounts", "_events", "_lock", "_outbox", "_tokens")

    def __init__(self, *, accounts: "MemoryAccountStore | None" = None) -> None:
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
        current = aware_utc(now)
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
        current = aware_utc(now)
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
        _ = aware_utc(now)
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
        current = aware_utc(now)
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
        _ = aware_utc(now)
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
        current = aware_utc(now)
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
        now = aware_utc(created_at) if created_at is not None else utc_now()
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
            if current.security_epoch >= MAX_SECURITY_EPOCH:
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
            if account.security_epoch >= MAX_SECURITY_EPOCH:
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
        occurred_at = aware_utc(now)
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
