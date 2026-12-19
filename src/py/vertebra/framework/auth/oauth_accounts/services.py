"""OAuth account linking, token refresh, and revocation."""

import asyncio
import logging
import threading
import uuid
from collections.abc import Callable, Mapping
from datetime import datetime
from typing import Any

import msgspec

from vertebra._vertebra import HttpClientError
from vertebra.framework.auth._common import aware_utc, utc_now
from vertebra.framework.auth.oauth import InvalidProviderGrantError, OAuthError, OAuthIdentity, ProviderTokenSet
from vertebra.framework.auth.oauth_accounts.models import (
    _REVOCABLE_TOKEN_TYPES,
    AccountLinkError,
    LinkedProviderAccount,
    OAuthAccountError,
    OAuthLinkProof,
    OAuthLinkPurpose,
    OAuthLoginOutcome,
    OAuthRevocationFailure,
    UnlinkOutcome,
    UnlinkStatus,
)
from vertebra.framework.auth.oauth_accounts.stores import OAuthAccountStore, OAuthTokenClient
from vertebra.framework.auth.oauth_accounts.tokens import (
    StoredProviderTokens,
    _needs_rotation,
    decode_provider_tokens,
    encode_provider_tokens,
)
from vertebra.framework.security.crypto import ProtectedSecret, SecretProtector
from vertebra.framework.security.events import SecurityEvent, SecurityEventSink, emit_security_event
from vertebra.framework.security.revocation import SecurityEpochStore
from vertebra.utils.validation import FrozenDict

__all__ = ("OAuthAccountService",)


class OAuthAccountService:
    """Coordinate OAuth login, step-up account linking/unlinking, single-flight refresh, and revocation."""

    __slots__ = (
        "_clock",
        "_epoch_store",
        "_event_sink",
        "_oauth_client",
        "_protector",
        "_provision_unknown",
        "_refresh_locks",
        "_refresh_locks_guard",
        "_store",
    )

    def __init__(
        self,
        store: OAuthAccountStore,
        *,
        protector: SecretProtector,
        oauth_client: OAuthTokenClient | None = None,
        epoch_store: SecurityEpochStore | None = None,
        event_sink: SecurityEventSink | None = None,
        provision_unknown: bool = True,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        """Initialize the OAuth account lifecycle coordinator.

        Args:
            store: Atomic persistence boundary for links, encrypted tokens, and revocation retries.
            protector: Rotatable AEAD ``SecretProtector`` encrypting stored provider tokens.
            oauth_client: Optional ``OAuthClient`` (or compatible ``OAuthTokenClient``) for refresh/revoke calls.
            epoch_store: Optional ``SecurityEpochStore`` used to validate live security epochs on proofs.
            event_sink: Optional ``SecurityEventSink`` receiving secret-free audit events.
            provision_unknown: Whether ``login`` may provision new local accounts for unseen identities.
            clock: Callable returning timezone-aware UTC ``datetime``.
        """
        self._store = store
        self._protector = protector
        self._oauth_client = oauth_client
        self._epoch_store = epoch_store
        self._event_sink = event_sink
        self._provision_unknown = provision_unknown
        self._clock: Callable[[], datetime] = clock or utc_now
        self._refresh_locks: dict[tuple[str, str, str], _RefreshLockEntry] = {}
        self._refresh_locks_guard = threading.Lock()

    @property
    def store(self) -> OAuthAccountStore:
        """Backing atomic OAuth account store."""
        return self._store

    @property
    def protector(self) -> SecretProtector:
        """Active AEAD secret protector for the token vault."""
        return self._protector

    async def login(
        self,
        provider: str,
        identity: OAuthIdentity,
        *,
        tokens: ProviderTokenSet | None = None,
    ) -> OAuthLoginOutcome:
        """Resolve or provision an account for ``identity``, optionally storing encrypted tokens."""
        now = aware_utc(self._clock())
        encrypt_cb: Callable[[str], ProtectedSecret] | None = None
        scopes: frozenset[str] = frozenset()
        expires_at: datetime | None = None
        if tokens is not None:
            resolved_tokens = tokens

            def _encrypt(account_id: str) -> ProtectedSecret:
                return encode_provider_tokens(
                    resolved_tokens,
                    self._protector,
                    account_id=account_id,
                    provider=provider,
                )

            encrypt_cb = _encrypt
            scopes = tokens.scopes
            expires_at = tokens.expires_at
        try:
            outcome = await self._store.login(
                provider,
                identity,
                encrypt_tokens=encrypt_cb,
                scopes=scopes,
                expires_at=expires_at,
                provision_unknown=self._provision_unknown,
                now=now,
            )
        except OAuthAccountError:
            await self._emit(
                operation="oauth.account.login",
                outcome="denied",
                occurred_at=now,
                correlation={"provider": provider},
            )
            raise
        await self._emit(
            operation="oauth.account.login",
            outcome="provisioned" if outcome.provisioned else "success",
            occurred_at=now,
            account_id=outcome.linked.account_id,
            correlation={
                "provider": provider,
                "provider_account_id": outcome.linked.provider_account_id,
                "tokens_retained": outcome.tokens_retained,
            },
        )
        return outcome

    async def link(
        self,
        account_id: str,
        provider: str,
        identity: OAuthIdentity,
        *,
        proof: OAuthLinkProof,
        tokens: ProviderTokenSet | None = None,
        expected_epoch: int | None = None,
    ) -> LinkedProviderAccount:
        """Verify an ``oauth-link`` step-up proof and link ``identity`` to ``account_id``."""
        now = aware_utc(self._clock())
        await self._verify_proof(
            proof,
            purpose="oauth-link",
            account_id=account_id,
            provider=provider,
            operation="oauth.account.link",
            expected_epoch=expected_epoch,
            now=now,
        )
        protected: ProtectedSecret | None = None
        scopes: frozenset[str] = frozenset()
        expires_at: datetime | None = None
        if tokens is not None:
            protected = encode_provider_tokens(
                tokens,
                self._protector,
                account_id=account_id,
                provider=provider,
            )
            scopes = tokens.scopes
            expires_at = tokens.expires_at
        try:
            linked = await self._store.link(
                account_id,
                provider,
                identity,
                protected_tokens=protected,
                scopes=scopes,
                expires_at=expires_at,
                now=now,
            )
        except AccountLinkError:
            await self._emit(
                operation="oauth.account.link",
                outcome="conflict",
                occurred_at=now,
                account_id=account_id,
                correlation={"provider": provider},
            )
            raise
        await self._emit(
            operation="oauth.account.link",
            outcome="success",
            occurred_at=now,
            account_id=account_id,
            correlation={
                "provider": provider,
                "provider_account_id": linked.provider_account_id,
                "tokens_retained": protected is not None,
            },
        )
        return linked

    async def upgrade_scopes(
        self,
        account_id: str,
        provider: str,
        identity: OAuthIdentity,
        *,
        proof: OAuthLinkProof,
        tokens: ProviderTokenSet,
        expected_epoch: int | None = None,
    ) -> LinkedProviderAccount:
        """Verify an ``oauth-scope-upgrade`` proof and update granted scopes and encrypted tokens."""
        now = aware_utc(self._clock())
        await self._verify_proof(
            proof,
            purpose="oauth-scope-upgrade",
            account_id=account_id,
            provider=provider,
            operation="oauth.account.scope_upgrade",
            expected_epoch=expected_epoch,
            now=now,
        )
        protected = encode_provider_tokens(
            tokens,
            self._protector,
            account_id=account_id,
            provider=provider,
        )
        linked = await self._store.upgrade(
            account_id,
            provider,
            identity,
            protected_tokens=protected,
            scopes=tokens.scopes,
            expires_at=tokens.expires_at,
            now=now,
        )
        await self._emit(
            operation="oauth.account.scope_upgrade",
            outcome="success",
            occurred_at=now,
            account_id=account_id,
            correlation={
                "provider": provider,
                "provider_account_id": linked.provider_account_id,
                "scopes": sorted(linked.scopes),
            },
        )
        return linked

    async def unlink(
        self,
        account_id: str,
        provider: str,
        provider_subject: str,
        *,
        proof: OAuthLinkProof,
        require_remaining: bool = True,
        expected_epoch: int | None = None,
    ) -> UnlinkOutcome:
        """Verify an ``oauth-unlink`` proof, guard final login method, discard tokens, and revoke upstream."""
        now = aware_utc(self._clock())
        await self._verify_proof(
            proof,
            purpose="oauth-unlink",
            account_id=account_id,
            provider=provider,
            operation="oauth.account.unlink",
            expected_epoch=expected_epoch,
            now=now,
        )
        stored = await self._store.get_tokens(account_id, provider, provider_subject)
        outcome = await self._store.unlink(
            account_id,
            provider,
            provider_subject,
            require_remaining=require_remaining,
            now=now,
        )
        if outcome.status is not UnlinkStatus.UNLINKED:
            await self._emit(
                operation="oauth.account.unlink",
                outcome=outcome.status.value,
                occurred_at=now,
                account_id=account_id,
                correlation={"provider": provider},
            )
            return outcome
        if stored is not None and self._oauth_client is not None:
            try:
                tokens = decode_provider_tokens(
                    stored.protected,
                    self._protector,
                    account_id=account_id,
                    provider=provider,
                )
            except Exception:
                _logger.exception("OAuth token decryption failed during unlink for provider %r", provider)
                failure = OAuthRevocationFailure(
                    provider_account_id=stored.reference.provider_account_id,
                    account_id=account_id,
                    provider=provider,
                    provider_subject=provider_subject,
                    failed_token_types=_REVOCABLE_TOKEN_TYPES,
                    occurred_at=now,
                    protected=stored.protected,
                    last_error="token_decryption_failed",
                )
                await self._store.stage_revocation_retry(failure)
                outcome = msgspec.structs.replace(outcome, revocation_failed=True)
            else:
                failed = await self._revoke_upstream_tokens(provider, tokens)
                if failed:
                    failure = OAuthRevocationFailure(
                        provider_account_id=stored.reference.provider_account_id,
                        account_id=account_id,
                        provider=provider,
                        provider_subject=provider_subject,
                        failed_token_types=failed,
                        occurred_at=now,
                        protected=stored.protected,
                        last_error="upstream_revocation_failed",
                    )
                    await self._store.stage_revocation_retry(failure)
                    outcome = msgspec.structs.replace(outcome, revocation_failed=True)
        await self._emit(
            operation="oauth.account.unlink",
            outcome=outcome.status.value,
            occurred_at=now,
            account_id=account_id,
            correlation={
                "provider": provider,
                "provider_account_id": outcome.provider_account_id,
                "revocation_failed": outcome.revocation_failed,
            },
        )
        return outcome

    async def refresh(
        self,
        account_id: str,
        provider: str,
        provider_subject: str,
    ) -> ProviderTokenSet:
        """Perform single-flight upstream token refresh with optimistic CAS, invalid-grant discard, and key rotation."""
        if self._oauth_client is None:
            raise OAuthAccountError("oauth_client_unavailable", "OAuth token client is not configured")
        now = aware_utc(self._clock())
        observed = await self._store.get_tokens(account_id, provider, provider_subject)
        if observed is None:
            raise OAuthAccountError("oauth_reauthorization_required", "No stored OAuth tokens available to refresh")
        lock_key = (account_id, provider, provider_subject)
        entry = self._acquire_refresh_lock(lock_key)
        try:
            async with entry.lock:
                stored = await self._store.get_tokens(account_id, provider, provider_subject)
                if stored is None:
                    raise OAuthAccountError(
                        "oauth_reauthorization_required",
                        "No stored OAuth tokens available to refresh",
                    )
                if stored.reference.version != observed.reference.version:
                    current_tokens = decode_provider_tokens(
                        stored.protected,
                        self._protector,
                        account_id=account_id,
                        provider=provider,
                    )
                    if _needs_rotation(self._protector, stored.protected):
                        await self._reencrypt_stored(stored, current_tokens, now=now)
                    return current_tokens
                current_tokens = decode_provider_tokens(
                    stored.protected,
                    self._protector,
                    account_id=account_id,
                    provider=provider,
                )
                if current_tokens.refresh_token is None:
                    raise OAuthAccountError(
                        "oauth_reauthorization_required",
                        "Stored OAuth tokens do not include a refresh token",
                    )
                rotated_key = _needs_rotation(self._protector, stored.protected)
                try:
                    refreshed = await self._oauth_client.refresh_token(
                        provider,
                        current_tokens.refresh_token,
                    )
                except InvalidProviderGrantError:
                    await self._store.discard_tokens(
                        account_id,
                        provider,
                        provider_subject,
                        expected_version=stored.reference.version,
                    )
                    await self._emit(
                        operation="oauth.token.refresh",
                        outcome="reauthorization_required",
                        occurred_at=now,
                        account_id=account_id,
                        correlation={
                            "provider": provider,
                            "provider_account_id": stored.reference.provider_account_id,
                        },
                    )
                    raise
                new_protected = encode_provider_tokens(
                    refreshed,
                    self._protector,
                    account_id=account_id,
                    provider=provider,
                )
                next_scopes = refreshed.scopes or stored.reference.scopes
                swapped = await self._store.replace_tokens(
                    account_id,
                    provider,
                    provider_subject,
                    expected_version=stored.reference.version,
                    protected=new_protected,
                    scopes=next_scopes,
                    expires_at=refreshed.expires_at,
                    now=now,
                )
                if not swapped:
                    await self._emit(
                        operation="oauth.token.refresh",
                        outcome="raced",
                        occurred_at=now,
                        account_id=account_id,
                        correlation={
                            "provider": provider,
                            "provider_account_id": stored.reference.provider_account_id,
                        },
                    )
                    raise OAuthAccountError(
                        "oauth_refresh_raced",
                        "Stored OAuth token version changed concurrently during refresh",
                    )
                await self._emit(
                    operation="oauth.token.refresh",
                    outcome="success",
                    occurred_at=now,
                    account_id=account_id,
                    correlation={
                        "provider": provider,
                        "provider_account_id": stored.reference.provider_account_id,
                        "key_rotated": rotated_key,
                        "version": stored.reference.version + 1,
                    },
                )
                return refreshed
        finally:
            self._release_refresh_lock(lock_key, entry)

    async def revoke(
        self,
        account_id: str,
        provider: str,
        provider_subject: str,
    ) -> bool:
        """Revoke stored tokens upstream, staging an encrypted retry record on transient failure."""
        if self._oauth_client is None:
            raise OAuthAccountError("oauth_client_unavailable", "OAuth token client is not configured")
        now = aware_utc(self._clock())
        stored = await self._store.get_tokens(account_id, provider, provider_subject)
        if stored is None:
            await self._emit(
                operation="oauth.token.revoke",
                outcome="no_tokens",
                occurred_at=now,
                account_id=account_id,
                correlation={"provider": provider},
            )
            return False
        tokens = decode_provider_tokens(
            stored.protected,
            self._protector,
            account_id=account_id,
            provider=provider,
        )
        failed, revoked_any = await self._revoke_upstream_tokens_with_status(provider, tokens)
        if failed:
            failure = OAuthRevocationFailure(
                provider_account_id=stored.reference.provider_account_id,
                account_id=account_id,
                provider=provider,
                provider_subject=provider_subject,
                failed_token_types=failed,
                occurred_at=now,
                protected=stored.protected,
                last_error="upstream_revocation_failed",
            )
            await self._store.stage_revocation_retry(
                failure,
                expected_version=stored.reference.version,
            )
            await self._emit(
                operation="oauth.token.revoke",
                outcome="retry_staged",
                occurred_at=now,
                account_id=account_id,
                correlation={
                    "provider": provider,
                    "provider_account_id": stored.reference.provider_account_id,
                    "failed_token_types": sorted(failed),
                },
            )
            return False
        await self._store.discard_tokens(
            account_id,
            provider,
            provider_subject,
            expected_version=stored.reference.version,
        )
        await self._emit(
            operation="oauth.token.revoke",
            outcome="success" if revoked_any else "discarded",
            occurred_at=now,
            account_id=account_id,
            correlation={
                "provider": provider,
                "provider_account_id": stored.reference.provider_account_id,
            },
        )
        return revoked_any

    async def get_tokens(
        self,
        account_id: str,
        provider: str,
        provider_subject: str,
    ) -> ProviderTokenSet | None:
        """Decrypt stored tokens and lazily re-encrypt them when ``protector`` has rotated keys."""
        stored = await self._store.get_tokens(account_id, provider, provider_subject)
        if stored is None:
            return None
        tokens = decode_provider_tokens(
            stored.protected,
            self._protector,
            account_id=account_id,
            provider=provider,
        )
        if _needs_rotation(self._protector, stored.protected):
            await self._reencrypt_stored(stored, tokens, now=aware_utc(self._clock()))
        return tokens

    async def resolve_provider_account(
        self,
        account_id: str,
        provider: str,
        provider_subject: str | None = None,
    ) -> LinkedProviderAccount | None:
        """Resolve one linked provider account owned by ``account_id``."""
        return await self._store.resolve_provider_account(account_id, provider, provider_subject)

    async def list_for_account(self, account_id: str) -> tuple[LinkedProviderAccount, ...]:
        """Return all linked provider accounts owned by ``account_id``."""
        return await self._store.list_for_account(account_id)

    async def list_revocation_retries(
        self,
        *,
        account_id: str | None = None,
    ) -> tuple[OAuthRevocationFailure, ...]:
        """Return staged revocation retry records."""
        return await self._store.list_revocation_retries(account_id=account_id)

    async def _verify_proof(
        self,
        proof: OAuthLinkProof,
        *,
        purpose: OAuthLinkPurpose,
        account_id: str,
        provider: str,
        operation: str,
        expected_epoch: int | None,
        now: datetime,
    ) -> None:
        resolved_epoch = expected_epoch
        if self._epoch_store is not None:
            live_epoch = await self._epoch_store.current_epoch(account_id)
            if resolved_epoch is not None and resolved_epoch != live_epoch:
                await self._emit(
                    operation=operation,
                    outcome="denied",
                    occurred_at=now,
                    account_id=account_id,
                    correlation={"provider": provider, "reason": "epoch_mismatch"},
                )
                raise OAuthAccountError("oauth_invalid_link_proof", "OAuth step-up proof security epoch mismatch")
            resolved_epoch = live_epoch
        if not proof.valid_for(purpose, account_id=account_id, expected_epoch=resolved_epoch, now=now):
            await self._emit(
                operation=operation,
                outcome="denied",
                occurred_at=now,
                account_id=account_id,
                correlation={"provider": provider, "reason": "invalid_proof"},
            )
            raise OAuthAccountError("oauth_invalid_link_proof", "OAuth step-up proof is invalid for this operation")

    async def _reencrypt_stored(
        self,
        stored: StoredProviderTokens,
        tokens: ProviderTokenSet,
        *,
        now: datetime,
    ) -> None:
        rotated = encode_provider_tokens(
            tokens,
            self._protector,
            account_id=stored.reference.account_id,
            provider=stored.reference.provider,
        )
        await self._store.replace_tokens(
            stored.reference.account_id,
            stored.reference.provider,
            stored.reference.provider_subject,
            expected_version=stored.reference.version,
            protected=rotated,
            scopes=stored.reference.scopes,
            expires_at=stored.reference.expires_at,
            now=now,
        )

    async def _revoke_upstream_tokens(
        self,
        provider: str,
        tokens: ProviderTokenSet,
    ) -> frozenset[str]:
        failed, _ = await self._revoke_upstream_tokens_with_status(provider, tokens)
        return failed

    async def _revoke_upstream_tokens_with_status(
        self,
        provider: str,
        tokens: ProviderTokenSet,
    ) -> tuple[frozenset[str], bool]:
        client = self._oauth_client
        if client is None:
            return frozenset(), False
        failed: set[str] = set()
        revoked_any = False
        if tokens.refresh_token is not None:
            try:
                if await client.revoke_token(provider, tokens.refresh_token, token_type_hint="refresh_token"):
                    revoked_any = True
            except (OAuthError, HttpClientError, RuntimeError, OSError):
                failed.add("refresh_token")
        try:
            if await client.revoke_token(provider, tokens.access_token, token_type_hint="access_token"):
                revoked_any = True
        except (OAuthError, HttpClientError, RuntimeError, OSError):
            failed.add("access_token")
        return frozenset(failed), revoked_any

    async def _emit(
        self,
        *,
        operation: str,
        outcome: str,
        occurred_at: datetime,
        account_id: str | None = None,
        correlation: Mapping[str, Any] | None = None,
    ) -> None:
        event = SecurityEvent(
            event_id=uuid.uuid4().hex,
            occurred_at=occurred_at,
            operation=operation,
            outcome=outcome,
            account_id=account_id,
            mechanism="oauth",
            correlation=FrozenDict.from_mapping(correlation) if correlation is not None else FrozenDict(),
        )
        await emit_security_event(self._event_sink, event)

    def _acquire_refresh_lock(self, key: tuple[str, str, str]) -> "_RefreshLockEntry":
        with self._refresh_locks_guard:
            entry = self._refresh_locks.get(key)
            if entry is None:
                entry = _RefreshLockEntry()
                self._refresh_locks[key] = entry
            entry.references += 1
            return entry

    def _release_refresh_lock(self, key: tuple[str, str, str], entry: "_RefreshLockEntry") -> None:
        with self._refresh_locks_guard:
            entry.references -= 1
            if entry.references == 0 and self._refresh_locks.get(key) is entry:
                del self._refresh_locks[key]


_logger = logging.getLogger(__name__)


class _RefreshLockEntry:
    __slots__ = ("lock", "references")

    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.references = 0
