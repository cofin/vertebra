"""In-memory provider account store and encrypted token vault."""

import threading
from collections.abc import Callable, Mapping
from datetime import datetime

import msgspec

from vertebra.framework.auth._common import aware_utc, is_strict_text
from vertebra.framework.auth.oauth import OAuthIdentity
from vertebra.framework.auth.oauth_accounts.models import (
    AccountLinkError,
    LinkedProviderAccount,
    OAuthAccountError,
    OAuthLoginOutcome,
    OAuthRevocationFailure,
    UnlinkOutcome,
    UnlinkStatus,
    _provider_account_id,
)
from vertebra.framework.auth.oauth_accounts.tokens import ProviderTokenReference, StoredProviderTokens
from vertebra.framework.security._crypto import ProtectedSecret
from vertebra.typing import ImproperConfigurationError

__all__ = ("MemoryOAuthAccountStore",)


class MemoryOAuthAccountStore:
    """Thread-safe in-memory OAuth account and encrypted token-vault store."""

    __slots__ = (
        "_identity_index",
        "_links",
        "_lock",
        "_method_counts",
        "_next_account",
        "_retries",
        "_vault",
    )

    def __init__(
        self,
        *,
        login_method_counts: Mapping[str, int] | None = None,
    ) -> None:
        """Initialize an empty in-memory account store with optional pre-existing local login-method counts.

        Args:
            login_method_counts: Initial non-OAuth login method counts (e.g., password or passkeys) per account.

        Raises:
            ImproperConfigurationError: When any account ID is blank or any count is negative.
        """
        counts: dict[str, int] = {}
        if login_method_counts is not None:
            for account_id, count in login_method_counts.items():
                if not is_strict_text(account_id) or isinstance(count, bool) or count < 0:
                    msg = "MemoryOAuthAccountStore.login_method_counts must map strict account IDs to non-negative ints"
                    raise ImproperConfigurationError(msg)
                counts[account_id] = count
        self._method_counts: dict[str, int] = counts
        self._identity_index: dict[tuple[str, str, str], str] = {}
        self._links: dict[str, LinkedProviderAccount] = {}
        self._vault: dict[str, StoredProviderTokens] = {}
        self._retries: dict[str, OAuthRevocationFailure] = {}
        self._next_account = 1
        self._lock = threading.Lock()

    async def login(
        self,
        provider: str,
        identity: OAuthIdentity,
        *,
        encrypt_tokens: Callable[[str], ProtectedSecret] | None = None,
        protected_tokens: ProtectedSecret | None = None,
        scopes: frozenset[str] = frozenset(),
        expires_at: datetime | None = None,
        provision_unknown: bool = True,
        now: datetime,
    ) -> OAuthLoginOutcome:
        """Atomically resolve an existing link or provision a new local account."""
        if not is_strict_text(provider):
            raise OAuthAccountError("oauth_invalid_provider", "Provider name must be non-empty strict text")
        now_utc = aware_utc(now)
        key = (provider, identity.issuer, identity.subject)
        with self._lock:
            existing_id = self._identity_index.get(key)
            if existing_id is not None:
                existing = self._links[existing_id]
                resolved_protected = (
                    encrypt_tokens(existing.account_id) if encrypt_tokens is not None else protected_tokens
                )
                updated_scopes = scopes or existing.scopes
                updated = msgspec.structs.replace(
                    existing,
                    scopes=updated_scopes,
                    updated_at=now_utc,
                    email=identity.email if identity.email is not None else existing.email,
                    display_name=identity.display_name if identity.display_name is not None else existing.display_name,
                )
                self._links[existing_id] = updated
                if resolved_protected is not None:
                    self._put_vault_locked(
                        updated,
                        protected=resolved_protected,
                        scopes=updated_scopes,
                        expires_at=expires_at,
                        now=now_utc,
                    )
                return OAuthLoginOutcome(
                    linked=updated,
                    provisioned=False,
                    tokens_retained=resolved_protected is not None,
                )
            if not provision_unknown:
                raise OAuthAccountError("oauth_account_unknown", "No local account is linked to this OAuth identity")
            existing_accounts = set(self._method_counts)
            existing_accounts.update(existing.account_id for existing in self._links.values())
            while f"account-{self._next_account}" in existing_accounts:
                self._next_account += 1
            account_id = f"account-{self._next_account}"
            resolved_protected = encrypt_tokens(account_id) if encrypt_tokens is not None else protected_tokens
            provider_account_id = _provider_account_id(provider, identity.issuer, identity.subject)
            linked = LinkedProviderAccount(
                provider_account_id=provider_account_id,
                account_id=account_id,
                provider=provider,
                issuer=identity.issuer,
                subject=identity.subject,
                scopes=scopes,
                linked_at=now_utc,
                updated_at=now_utc,
                email=identity.email,
                display_name=identity.display_name,
            )
            self._next_account += 1
            self._identity_index[key] = provider_account_id
            self._links[provider_account_id] = linked
            self._method_counts[account_id] = self._method_counts.get(account_id, 0) + 1
            if resolved_protected is not None:
                self._put_vault_locked(
                    linked,
                    protected=resolved_protected,
                    scopes=scopes,
                    expires_at=expires_at,
                    now=now_utc,
                )
            return OAuthLoginOutcome(
                linked=linked,
                provisioned=True,
                tokens_retained=resolved_protected is not None,
            )

    async def link(
        self,
        account_id: str,
        provider: str,
        identity: OAuthIdentity,
        *,
        protected_tokens: ProtectedSecret | None = None,
        scopes: frozenset[str] = frozenset(),
        expires_at: datetime | None = None,
        now: datetime,
    ) -> LinkedProviderAccount:
        """Atomically link an external provider identity to ``account_id``."""
        if not is_strict_text(account_id) or not is_strict_text(provider):
            raise OAuthAccountError("oauth_invalid_link", "Account ID and provider must be non-empty strict text")
        now_utc = aware_utc(now)
        key = (provider, identity.issuer, identity.subject)
        with self._lock:
            existing_id = self._identity_index.get(key)
            if existing_id is not None:
                existing = self._links[existing_id]
                if existing.account_id != account_id:
                    raise AccountLinkError
                updated_scopes = scopes or existing.scopes
                linked = msgspec.structs.replace(
                    existing,
                    scopes=updated_scopes,
                    updated_at=now_utc,
                    email=identity.email if identity.email is not None else existing.email,
                    display_name=identity.display_name if identity.display_name is not None else existing.display_name,
                )
                self._links[existing_id] = linked
            else:
                provider_account_id = _provider_account_id(provider, identity.issuer, identity.subject)
                linked = LinkedProviderAccount(
                    provider_account_id=provider_account_id,
                    account_id=account_id,
                    provider=provider,
                    issuer=identity.issuer,
                    subject=identity.subject,
                    scopes=scopes,
                    linked_at=now_utc,
                    updated_at=now_utc,
                    email=identity.email,
                    display_name=identity.display_name,
                )
                self._identity_index[key] = provider_account_id
                self._links[provider_account_id] = linked
                self._method_counts[account_id] = self._method_counts.get(account_id, 0) + 1
            if protected_tokens is not None:
                self._put_vault_locked(
                    linked,
                    protected=protected_tokens,
                    scopes=linked.scopes,
                    expires_at=expires_at,
                    now=now_utc,
                )
            return linked

    async def upgrade(
        self,
        account_id: str,
        provider: str,
        identity: OAuthIdentity,
        *,
        protected_tokens: ProtectedSecret | None = None,
        scopes: frozenset[str] = frozenset(),
        expires_at: datetime | None = None,
        now: datetime,
    ) -> LinkedProviderAccount:
        """Atomically update granted scopes and encrypted tokens for an existing account link."""
        if not is_strict_text(account_id) or not is_strict_text(provider):
            raise OAuthAccountError("oauth_invalid_upgrade", "Account ID and provider must be non-empty strict text")
        now_utc = aware_utc(now)
        key = (provider, identity.issuer, identity.subject)
        with self._lock:
            existing_id = self._identity_index.get(key)
            if existing_id is None:
                raise OAuthAccountError("oauth_account_not_found", "Linked OAuth provider account was not found")
            existing = self._links[existing_id]
            if existing.account_id != account_id:
                raise AccountLinkError
            updated_scopes = scopes or existing.scopes
            updated = msgspec.structs.replace(
                existing,
                scopes=updated_scopes,
                updated_at=now_utc,
                email=identity.email if identity.email is not None else existing.email,
                display_name=identity.display_name if identity.display_name is not None else existing.display_name,
            )
            self._links[existing_id] = updated
            if protected_tokens is not None:
                self._put_vault_locked(
                    updated,
                    protected=protected_tokens,
                    scopes=updated_scopes,
                    expires_at=expires_at,
                    now=now_utc,
                )
            return updated

    async def unlink(
        self,
        account_id: str,
        provider: str,
        provider_subject: str,
        *,
        require_remaining: bool = True,
        now: datetime,
    ) -> UnlinkOutcome:
        """Atomically remove one owned link and discard its vault tokens if a login method remains."""
        if not is_strict_text(account_id) or not is_strict_text(provider) or not is_strict_text(provider_subject):
            raise OAuthAccountError("oauth_invalid_unlink", "Account ID, provider, and subject must be non-empty text")
        aware_utc(now)
        with self._lock:
            linked = self._find_link_locked(account_id, provider, provider_subject)
            if linked is None:
                return UnlinkOutcome(status=UnlinkStatus.NOT_FOUND)
            method_count = self._method_counts.get(account_id, 0)
            if require_remaining and method_count <= 1:
                return UnlinkOutcome(status=UnlinkStatus.FINAL_METHOD)
            self._vault.pop(linked.provider_account_id, None)
            del self._links[linked.provider_account_id]
            del self._identity_index[(linked.provider, linked.issuer, linked.subject)]
            self._method_counts[account_id] = max(0, method_count - 1)
            return UnlinkOutcome(
                status=UnlinkStatus.UNLINKED,
                provider_account_id=linked.provider_account_id,
            )

    async def get_tokens(
        self,
        account_id: str,
        provider: str,
        provider_subject: str,
    ) -> StoredProviderTokens | None:
        """Return the encrypted token record owned by ``(account_id, provider, provider_subject)``."""
        with self._lock:
            linked = self._find_link_locked(account_id, provider, provider_subject)
            if linked is None:
                return None
            return self._vault.get(linked.provider_account_id)

    async def replace_tokens(
        self,
        account_id: str,
        provider: str,
        provider_subject: str,
        *,
        expected_version: int,
        protected: ProtectedSecret,
        scopes: frozenset[str],
        expires_at: datetime | None,
        now: datetime,
    ) -> bool:
        """Compare-and-swap stored encrypted tokens only when ``current.reference.version == expected_version``."""
        if isinstance(expected_version, bool) or expected_version < 1:
            raise OAuthAccountError("oauth_invalid_version", "Expected token version must be a positive integer")
        now_utc = aware_utc(now)
        with self._lock:
            linked = self._find_link_locked(account_id, provider, provider_subject)
            if linked is None:
                return False
            current = self._vault.get(linked.provider_account_id)
            if current is None or current.reference.version != expected_version:
                return False
            next_scopes = scopes or current.reference.scopes
            next_ref = ProviderTokenReference(
                provider_account_id=linked.provider_account_id,
                account_id=linked.account_id,
                provider=linked.provider,
                provider_subject=linked.subject,
                version=expected_version + 1,
                scopes=next_scopes,
                expires_at=expires_at,
                updated_at=now_utc,
            )
            self._vault[linked.provider_account_id] = StoredProviderTokens(
                reference=next_ref,
                protected=protected,
            )
            if next_scopes != linked.scopes:
                self._links[linked.provider_account_id] = msgspec.structs.replace(
                    linked,
                    scopes=next_scopes,
                    updated_at=now_utc,
                )
            return True

    async def discard_tokens(
        self,
        account_id: str,
        provider: str,
        provider_subject: str,
        *,
        expected_version: int | None = None,
    ) -> bool:
        """Delete stored vault tokens, optionally checking ``expected_version`` first."""
        with self._lock:
            linked = self._find_link_locked(account_id, provider, provider_subject)
            if linked is None:
                return False
            current = self._vault.get(linked.provider_account_id)
            if current is None:
                return False
            if expected_version is not None and current.reference.version != expected_version:
                return False
            del self._vault[linked.provider_account_id]
            return True

    async def stage_revocation_retry(
        self,
        failure: OAuthRevocationFailure,
        *,
        expected_version: int | None = None,
    ) -> bool:
        """Store an encrypted revocation retry record and discard active tokens matching ``expected_version``."""
        with self._lock:
            if expected_version is not None:
                current = self._vault.get(failure.provider_account_id)
                if current is None or current.reference.version != expected_version:
                    return False
                del self._vault[failure.provider_account_id]
            previous = self._retries.get(failure.provider_account_id)
            staged = (
                msgspec.structs.replace(failure, attempts=previous.attempts + 1) if previous is not None else failure
            )
            self._retries[failure.provider_account_id] = staged
            return True

    async def list_revocation_retries(
        self,
        *,
        account_id: str | None = None,
    ) -> tuple[OAuthRevocationFailure, ...]:
        """Return an immutable snapshot of staged revocation retry records."""
        with self._lock:
            if account_id is None:
                return tuple(self._retries.values())
            return tuple(record for record in self._retries.values() if record.account_id == account_id)

    async def resolve_provider_account(
        self,
        account_id: str,
        provider: str,
        provider_subject: str | None = None,
    ) -> LinkedProviderAccount | None:
        """Resolve one account-owned provider link by provider and optional subject."""
        if not is_strict_text(account_id) or not is_strict_text(provider):
            raise OAuthAccountError("oauth_invalid_lookup", "Account ID and provider must be non-empty strict text")
        with self._lock:
            if provider_subject is not None:
                return self._find_link_locked(account_id, provider, provider_subject)
            matches = [
                linked
                for linked in self._links.values()
                if linked.account_id == account_id and linked.provider == provider
            ]
        if len(matches) > 1:
            raise OAuthAccountError(
                "oauth_ambiguous_provider", "Multiple provider subjects are linked for this account"
            )
        return matches[0] if matches else None

    async def list_for_account(self, account_id: str) -> tuple[LinkedProviderAccount, ...]:
        """Return all linked provider accounts owned by ``account_id``."""
        if not is_strict_text(account_id):
            raise OAuthAccountError("oauth_invalid_lookup", "Account ID must be non-empty strict text")
        with self._lock:
            return tuple(linked for linked in self._links.values() if linked.account_id == account_id)

    def _find_link_locked(
        self,
        account_id: str,
        provider: str,
        provider_subject: str,
    ) -> LinkedProviderAccount | None:
        for linked in self._links.values():
            if linked.account_id == account_id and linked.provider == provider and linked.subject == provider_subject:
                return linked
        return None

    def _put_vault_locked(
        self,
        linked: LinkedProviderAccount,
        *,
        protected: ProtectedSecret,
        scopes: frozenset[str],
        expires_at: datetime | None,
        now: datetime,
    ) -> StoredProviderTokens:
        previous = self._vault.get(linked.provider_account_id)
        version = 1 if previous is None else previous.reference.version + 1
        reference = ProviderTokenReference(
            provider_account_id=linked.provider_account_id,
            account_id=linked.account_id,
            provider=linked.provider,
            provider_subject=linked.subject,
            version=version,
            scopes=scopes,
            expires_at=expires_at,
            updated_at=now,
        )
        record = StoredProviderTokens(reference=reference, protected=protected)
        self._vault[linked.provider_account_id] = record
        return record
