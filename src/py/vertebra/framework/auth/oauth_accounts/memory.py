"""In-memory provider account store and encrypted token vault."""

import threading
from collections.abc import Callable, Mapping
from datetime import datetime

import msgspec

from vertebra.framework.auth.oauth import OAuthIdentity
from vertebra.framework.auth.oauth_accounts.models import (
    AccountLinkError,
    LinkedProviderAccount,
    OAuthAccountError,
    OAuthLoginOutcome,
    OAuthRevocationFailure,
    UnlinkOutcome,
    UnlinkStatus,
)
from vertebra.framework.auth.oauth_accounts.models import provider_account_id as build_provider_account_id
from vertebra.framework.auth.oauth_accounts.tokens import ProviderTokenReference, StoredProviderTokens
from vertebra.framework.security.crypto import ProtectedSecret
from vertebra.framework.security.revocation import aware_utc as aware_utc
from vertebra.framework.security.revocation import is_strict_text as is_strict_text
from vertebra.typing import ImproperConfigurationError

__all__ = ("MemoryOAuthAccountStore",)


class MemoryOAuthAccountStore:
    """Thread-safe in-memory OAuth account and encrypted token-vault store."""

    __slots__ = (
        "_account_ids",
        "_by_account",
        "_by_account_provider_subject",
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
        self._account_ids: set[str] = set(counts)
        self._identity_index: dict[tuple[str, str, str], str] = {}
        self._by_account_provider_subject: dict[tuple[str, str, str], dict[str, str]] = {}
        self._by_account: dict[str, dict[str, None]] = {}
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
                updated = self._update_link_locked(
                    existing,
                    identity=identity,
                    scopes=scopes,
                    protected_tokens=resolved_protected,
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
            while f"account-{self._next_account}" in self._account_ids:
                self._next_account += 1
            account_id = f"account-{self._next_account}"
            resolved_protected = encrypt_tokens(account_id) if encrypt_tokens is not None else protected_tokens
            self._next_account += 1
            linked = self._create_link_locked(
                account_id=account_id,
                provider=provider,
                identity=identity,
                scopes=scopes,
                protected_tokens=resolved_protected,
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
        with self._lock:
            existing_id = self._identity_index.get((provider, identity.issuer, identity.subject))
            if existing_id is not None:
                existing = self._links[existing_id]
                if existing.account_id != account_id:
                    raise AccountLinkError
                return self._update_link_locked(
                    existing,
                    identity=identity,
                    scopes=scopes,
                    protected_tokens=protected_tokens,
                    expires_at=expires_at,
                    now=now_utc,
                )
            return self._create_link_locked(
                account_id=account_id,
                provider=provider,
                identity=identity,
                scopes=scopes,
                protected_tokens=protected_tokens,
                expires_at=expires_at,
                now=now_utc,
            )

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
        with self._lock:
            existing_id = self._identity_index.get((provider, identity.issuer, identity.subject))
            if existing_id is None:
                raise OAuthAccountError("oauth_account_not_found", "Linked OAuth provider account was not found")
            existing = self._links[existing_id]
            if existing.account_id != account_id:
                raise AccountLinkError
            return self._update_link_locked(
                existing,
                identity=identity,
                scopes=scopes,
                protected_tokens=protected_tokens,
                expires_at=expires_at,
                now=now_utc,
            )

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
            aps_key = (linked.account_id, linked.provider, linked.subject)
            by_issuer = self._by_account_provider_subject.get(aps_key)
            if by_issuer is not None:
                by_issuer.pop(linked.issuer, None)
                if not by_issuer:
                    del self._by_account_provider_subject[aps_key]
            account_links = self._by_account.get(account_id)
            if account_links is not None:
                account_links.pop(linked.provider_account_id, None)
                if not account_links:
                    del self._by_account[account_id]
            self._method_counts[account_id] = max(0, method_count - 1)
            return UnlinkOutcome(status=UnlinkStatus.UNLINKED, provider_account_id=linked.provider_account_id)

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
            link_ids = self._by_account.get(account_id)
            if not link_ids:
                return None
            matches = [self._links[lid] for lid in link_ids if self._links[lid].provider == provider]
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
            link_ids = self._by_account.get(account_id)
            if not link_ids:
                return ()
            return tuple(self._links[lid] for lid in link_ids)

    def _find_link_locked(
        self,
        account_id: str,
        provider: str,
        provider_subject: str,
    ) -> LinkedProviderAccount | None:
        by_issuer = self._by_account_provider_subject.get((account_id, provider, provider_subject))
        if not by_issuer:
            return None
        return self._links.get(next(iter(by_issuer.values())))

    def _create_link_locked(
        self,
        *,
        account_id: str,
        provider: str,
        identity: OAuthIdentity,
        scopes: frozenset[str],
        protected_tokens: ProtectedSecret | None,
        expires_at: datetime | None,
        now: datetime,
    ) -> LinkedProviderAccount:
        provider_account_id = build_provider_account_id(provider, identity.issuer, identity.subject)
        linked = LinkedProviderAccount(
            provider_account_id=provider_account_id,
            account_id=account_id,
            provider=provider,
            issuer=identity.issuer,
            subject=identity.subject,
            scopes=scopes,
            linked_at=now,
            updated_at=now,
            email=identity.email,
            display_name=identity.display_name,
        )
        self._identity_index[(provider, identity.issuer, identity.subject)] = provider_account_id
        self._by_account_provider_subject.setdefault((account_id, provider, identity.subject), {})[identity.issuer] = (
            provider_account_id
        )
        self._by_account.setdefault(account_id, {})[provider_account_id] = None
        self._account_ids.add(account_id)
        self._links[provider_account_id] = linked
        self._method_counts[account_id] = self._method_counts.get(account_id, 0) + 1
        if protected_tokens is not None:
            self._put_vault_locked(linked, protected=protected_tokens, scopes=scopes, expires_at=expires_at, now=now)
        return linked

    def _update_link_locked(
        self,
        existing: LinkedProviderAccount,
        *,
        identity: OAuthIdentity,
        scopes: frozenset[str],
        protected_tokens: ProtectedSecret | None,
        expires_at: datetime | None,
        now: datetime,
    ) -> LinkedProviderAccount:
        updated_scopes = scopes or existing.scopes
        updated = msgspec.structs.replace(
            existing,
            scopes=updated_scopes,
            updated_at=now,
            email=identity.email if identity.email is not None else existing.email,
            display_name=identity.display_name if identity.display_name is not None else existing.display_name,
        )
        self._links[existing.provider_account_id] = updated
        if protected_tokens is not None:
            self._put_vault_locked(
                updated, protected=protected_tokens, scopes=updated_scopes, expires_at=expires_at, now=now
            )
        return updated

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
