"""OAuth provider and account store protocols."""

from collections.abc import Callable, Sequence
from datetime import datetime
from typing import Protocol, runtime_checkable

from vertebra.framework.auth.oauth import OAuthIdentity, ProviderTokenSet
from vertebra.framework.auth.oauth_accounts.models import (
    LinkedProviderAccount,
    OAuthLoginOutcome,
    OAuthRevocationFailure,
    UnlinkOutcome,
)
from vertebra.framework.auth.oauth_accounts.tokens import StoredProviderTokens
from vertebra.framework.security._crypto import ProtectedSecret

__all__ = ("OAuthAccountStore", "OAuthTokenClient")


@runtime_checkable
class OAuthTokenClient(Protocol):
    """Protocol implemented by ``OAuthClient`` for upstream token refresh and revocation."""

    async def refresh_token(
        self,
        provider: str,
        refresh_token: str,
        *,
        scopes: Sequence[str] | str | None = None,
    ) -> ProviderTokenSet:
        """Exchange a refresh token for a new provider token set."""
        ...

    async def revoke_token(
        self,
        provider: str,
        token: str,
        *,
        token_type_hint: str | None = None,
    ) -> bool:
        """Revoke an access or refresh token upstream."""
        ...


@runtime_checkable
class OAuthAccountStore(Protocol):
    """Atomic persistence contract for linked OAuth accounts, encrypted tokens, and revocation retries."""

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
        """Atomically resolve or provision a local account and optionally retain encrypted tokens."""
        ...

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
        """Atomically link an external provider identity to ``account_id`` and store optional tokens."""
        ...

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
        ...

    async def unlink(
        self,
        account_id: str,
        provider: str,
        provider_subject: str,
        *,
        require_remaining: bool = True,
        now: datetime,
    ) -> UnlinkOutcome:
        """Atomically remove one provider link and its vault tokens while enforcing remaining login methods."""
        ...

    async def get_tokens(
        self,
        account_id: str,
        provider: str,
        provider_subject: str,
    ) -> StoredProviderTokens | None:
        """Return the encrypted token envelope and optimistic version reference if present."""
        ...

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
        """Atomically compare-and-swap stored encrypted tokens only when ``version == expected_version``."""
        ...

    async def discard_tokens(
        self,
        account_id: str,
        provider: str,
        provider_subject: str,
        *,
        expected_version: int | None = None,
    ) -> bool:
        """Discard stored tokens, optionally only when the current version matches ``expected_version``."""
        ...

    async def stage_revocation_retry(
        self,
        failure: OAuthRevocationFailure,
        *,
        expected_version: int | None = None,
    ) -> bool:
        """Persist an encrypted revocation retry record and discard active tokens at ``expected_version``."""
        ...

    async def list_revocation_retries(
        self,
        *,
        account_id: str | None = None,
    ) -> tuple[OAuthRevocationFailure, ...]:
        """Return staged upstream revocation retry records, optionally filtered by ``account_id``."""
        ...

    async def resolve_provider_account(
        self,
        account_id: str,
        provider: str,
        provider_subject: str | None = None,
    ) -> LinkedProviderAccount | None:
        """Resolve one linked provider account owned by ``account_id``."""
        ...

    async def list_for_account(self, account_id: str) -> tuple[LinkedProviderAccount, ...]:
        """Return all linked provider accounts owned by ``account_id``."""
        ...
