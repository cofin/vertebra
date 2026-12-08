"""OAuth account linking, unlinking, single-flight token refresh, and encrypted provider-token vault."""

from __future__ import annotations

import hashlib
import logging
import threading
import uuid
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Final, Literal, Protocol, runtime_checkable

import anyio
import msgspec

from vertebra._vertebra import HttpClientError
from vertebra.framework.auth.oauth import (
    InvalidProviderGrantError,
    OAuthError,
    OAuthIdentity,
    ProviderTokenSet,
)
from vertebra.framework.security._crypto import ProtectedSecret, SecretProtector
from vertebra.framework.security.events import SecurityEvent, SecurityEventSink, emit_security_event
from vertebra.framework.security.revocation import SecurityEpochStore
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json_sorted
from vertebra.utils.validation import FrozenDict

__all__ = (
    "LINK_PURPOSES",
    "AccountLinkError",
    "InvalidProviderGrantError",
    "LinkedProviderAccount",
    "MemoryOAuthAccountStore",
    "OAuthAccountError",
    "OAuthAccountService",
    "OAuthAccountStore",
    "OAuthLinkProof",
    "OAuthLinkPurpose",
    "OAuthLoginOutcome",
    "OAuthRevocationFailure",
    "OAuthTokenClient",
    "ProviderTokenReference",
    "StoredProviderTokens",
    "UnlinkOutcome",
    "UnlinkStatus",
    "decode_provider_tokens",
    "encode_provider_tokens",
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
            if not _is_strict_text(value):
                msg = f"LinkedProviderAccount.{label} must be non-empty strict text"
                raise ValueError(msg)
        if any(not _is_strict_text(scope) for scope in self.scopes):
            msg = "LinkedProviderAccount.scopes entries must be non-empty strict text"
            raise ValueError(msg)
        linked_utc = _aware_utc(self.linked_at)
        if linked_utc is not self.linked_at:
            msgspec.structs.force_setattr(self, "linked_at", linked_utc)
        if self.updated_at is not None:
            updated_utc = _aware_utc(self.updated_at)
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


class ProviderTokenReference(msgspec.Struct, frozen=True, kw_only=True):
    """Secret-free optimistic token-vault metadata carrying an atomic version counter."""

    provider_account_id: str
    account_id: str
    provider: str
    provider_subject: str
    version: int
    scopes: frozenset[str] = msgspec.field(default_factory=frozenset)
    expires_at: datetime | None = None
    updated_at: datetime | None = None

    def __post_init__(self) -> None:
        """Validate identifiers, positive optimistic version, and UTC timestamps."""
        for label, value in (
            ("provider_account_id", self.provider_account_id),
            ("account_id", self.account_id),
            ("provider", self.provider),
            ("provider_subject", self.provider_subject),
        ):
            if not _is_strict_text(value):
                msg = f"ProviderTokenReference.{label} must be non-empty strict text"
                raise ValueError(msg)
        if isinstance(self.version, bool) or self.version < 1:
            msg = "ProviderTokenReference.version must be a positive integer"
            raise ValueError(msg)
        if any(not _is_strict_text(scope) for scope in self.scopes):
            msg = "ProviderTokenReference.scopes entries must be non-empty strict text"
            raise ValueError(msg)
        if self.expires_at is not None:
            expires_utc = _aware_utc(self.expires_at)
            if expires_utc is not self.expires_at:
                msgspec.structs.force_setattr(self, "expires_at", expires_utc)
        if self.updated_at is not None:
            updated_utc = _aware_utc(self.updated_at)
            if updated_utc is not self.updated_at:
                msgspec.structs.force_setattr(self, "updated_at", updated_utc)


class StoredProviderTokens(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Versioned AEAD-encrypted provider token envelope paired with secret-free metadata."""

    reference: ProviderTokenReference
    protected: ProtectedSecret

    def __repr__(self) -> str:
        """Return a redacted representation omitting encrypted token ciphertext and nonce."""
        return f"StoredProviderTokens(reference={self.reference!r}, key_version={self.protected.key_version!r})"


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
            if not _is_strict_text(value):
                msg = f"OAuthRevocationFailure.{label} must be non-empty strict text"
                raise ValueError(msg)
        if not self.failed_token_types or not self.failed_token_types.issubset(_REVOCABLE_TOKEN_TYPES):
            msg = "OAuthRevocationFailure.failed_token_types must be a non-empty subset of access_token/refresh_token"
            raise ValueError(msg)
        if isinstance(self.attempts, bool) or self.attempts < 1:
            msg = "OAuthRevocationFailure.attempts must be a positive integer"
            raise ValueError(msg)
        occurred_utc = _aware_utc(self.occurred_at)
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
        if not _is_strict_text(self.account_id):
            msg = "OAuthLinkProof.account_id must be non-empty strict text"
            raise ValueError(msg)
        if not _is_valid_link_purpose(self.purpose):
            msg = f"OAuthLinkProof.purpose must be one of {sorted(LINK_PURPOSES)}"
            raise ValueError(msg)
        if not _valid_security_epoch(self.security_epoch):
            msg = "OAuthLinkProof.security_epoch must be a non-negative 64-bit integer"
            raise ValueError(msg)
        if self.transaction_account_id is not None and not _is_strict_text(self.transaction_account_id):
            msg = "OAuthLinkProof.transaction_account_id must be non-empty strict text when provided"
            raise ValueError(msg)
        if self.transaction_security_epoch is not None and not _valid_security_epoch(self.transaction_security_epoch):
            msg = "OAuthLinkProof.transaction_security_epoch must be a non-negative 64-bit integer"
            raise ValueError(msg)
        if self.issued_at is not None:
            issued_utc = _aware_utc(self.issued_at)
            if issued_utc is not self.issued_at:
                msgspec.structs.force_setattr(self, "issued_at", issued_utc)
        if self.expires_at is not None:
            expires_utc = _aware_utc(self.expires_at)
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
        return not (self.expires_at is not None and now is not None and _aware_utc(now) >= self.expires_at)


def encode_provider_tokens(
    tokens: ProviderTokenSet,
    protector: SecretProtector,
    *,
    account_id: str,
    provider: str,
) -> ProtectedSecret:
    """Serialize and AEAD-encrypt ``tokens`` bound via AAD to ``(account_id, provider)``.

    Args:
        tokens: Validated provider OAuth token set.
        protector: Secret protector performing authenticated encryption.
        account_id: Owning local application account identifier.
        provider: Registered OAuth provider name.

    Returns:
        Versioned ``ProtectedSecret`` envelope bound to ``(account_id, provider)``.
    """
    aad = _token_vault_aad(account_id, provider)
    payload = encode_json_sorted(
        {
            "access_token": tokens.access_token,
            "expires_at": tokens.expires_at.astimezone(UTC).isoformat() if tokens.expires_at is not None else None,
            "expires_in": tokens.expires_in,
            "id_token": tokens.id_token,
            "refresh_token": tokens.refresh_token,
            "scope": tokens.scope,
            "token_type": tokens.token_type,
        }
    )
    return protector.protect(payload, associated_data=aad)


def decode_provider_tokens(
    protected: ProtectedSecret,
    protector: SecretProtector,
    *,
    account_id: str,
    provider: str,
) -> ProviderTokenSet:
    """Authenticate, decrypt, and reconstruct a ``ProviderTokenSet`` bound to ``(account_id, provider)``.

    Args:
        protected: Encrypted token envelope produced by ``encode_provider_tokens``.
        protector: Secret protector holding the key matching ``protected.key_version``.
        account_id: Expected owning local account identifier.
        provider: Expected registered OAuth provider name.

    Returns:
        Decrypted and validated ``ProviderTokenSet``.

    Raises:
        ValueError: When key version is unknown or decrypted payload is malformed.
        cryptography.exceptions.InvalidTag: When ciphertext or AAD authentication fails.
    """
    aad = _token_vault_aad(account_id, provider)
    plaintext = protector.unprotect(protected, associated_data=aad)
    try:
        document = decode_json(plaintext)
    except (msgspec.DecodeError, UnicodeError) as exc:
        msg = "Provider token payload is invalid"
        raise ValueError(msg) from exc
    if not isinstance(document, dict):
        msg = "Provider token payload is invalid"
        raise ValueError(msg)
    access_token = document.get("access_token")
    token_type = document.get("token_type", "Bearer")
    refresh_token = document.get("refresh_token")
    expires_in = document.get("expires_in")
    raw_expires_at = document.get("expires_at")
    scope = document.get("scope")
    id_token = document.get("id_token")
    if (
        not isinstance(access_token, str)
        or not isinstance(token_type, str)
        or (refresh_token is not None and not isinstance(refresh_token, str))
        or (expires_in is not None and (isinstance(expires_in, bool) or not isinstance(expires_in, int)))
        or (raw_expires_at is not None and not isinstance(raw_expires_at, str))
        or (scope is not None and not isinstance(scope, str))
        or (id_token is not None and not isinstance(id_token, str))
    ):
        msg = "Provider token payload is invalid"
        raise ValueError(msg)
    expires_at = datetime.fromisoformat(raw_expires_at) if raw_expires_at is not None else None
    return ProviderTokenSet(
        access_token=access_token,
        token_type=token_type,
        refresh_token=refresh_token,
        expires_in=expires_in,
        expires_at=expires_at,
        scope=scope,
        id_token=id_token,
    )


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
                if not _is_strict_text(account_id) or isinstance(count, bool) or count < 0:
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
        if not _is_strict_text(provider):
            raise OAuthAccountError("oauth_invalid_provider", "Provider name must be non-empty strict text")
        now_utc = _aware_utc(now)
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
        if not _is_strict_text(account_id) or not _is_strict_text(provider):
            raise OAuthAccountError("oauth_invalid_link", "Account ID and provider must be non-empty strict text")
        now_utc = _aware_utc(now)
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
        if not _is_strict_text(account_id) or not _is_strict_text(provider):
            raise OAuthAccountError("oauth_invalid_upgrade", "Account ID and provider must be non-empty strict text")
        now_utc = _aware_utc(now)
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
        if not _is_strict_text(account_id) or not _is_strict_text(provider) or not _is_strict_text(provider_subject):
            raise OAuthAccountError("oauth_invalid_unlink", "Account ID, provider, and subject must be non-empty text")
        _aware_utc(now)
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
        now_utc = _aware_utc(now)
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
        if not _is_strict_text(account_id) or not _is_strict_text(provider):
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
        if not _is_strict_text(account_id):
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
        self._clock: Callable[[], datetime] = clock or _utc_now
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
        now = _aware_utc(self._clock())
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
        now = _aware_utc(self._clock())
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
        now = _aware_utc(self._clock())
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
        now = _aware_utc(self._clock())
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
        now = _aware_utc(self._clock())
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
        now = _aware_utc(self._clock())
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
            await self._reencrypt_stored(stored, tokens, now=_aware_utc(self._clock()))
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

    def _acquire_refresh_lock(self, key: tuple[str, str, str]) -> _RefreshLockEntry:
        with self._refresh_locks_guard:
            entry = self._refresh_locks.get(key)
            if entry is None:
                entry = _RefreshLockEntry()
                self._refresh_locks[key] = entry
            entry.references += 1
            return entry

    def _release_refresh_lock(self, key: tuple[str, str, str], entry: _RefreshLockEntry) -> None:
        with self._refresh_locks_guard:
            entry.references -= 1
            if entry.references == 0 and self._refresh_locks.get(key) is entry:
                del self._refresh_locks[key]


_ASCII_CONTROL_LIMIT: Final[int] = 32
_ASCII_DELETE: Final[int] = 127
_MAX_EPOCH: Final[int] = (1 << 63) - 1
_REVOCABLE_TOKEN_TYPES: Final[frozenset[str]] = frozenset({"access_token", "refresh_token"})
_logger = logging.getLogger(__name__)


class _RefreshLockEntry:
    __slots__ = ("lock", "references")

    def __init__(self) -> None:
        self.lock = anyio.Lock()
        self.references = 0


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _aware_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        msg = "Timestamp must be a timezone-aware datetime"
        raise ValueError(msg)
    return value.astimezone(UTC)


def _is_strict_text(value: str) -> bool:
    if not value or value != value.strip():
        return False
    return all(ord(ch) >= _ASCII_CONTROL_LIMIT and ord(ch) != _ASCII_DELETE for ch in value)


def _is_valid_link_purpose(value: str) -> bool:
    return value in LINK_PURPOSES


def _valid_security_epoch(value: int) -> bool:
    return not isinstance(value, bool) and 0 <= value <= _MAX_EPOCH


def _token_vault_aad(account_id: str, provider: str) -> bytes:
    if not _is_strict_text(account_id) or not _is_strict_text(provider):
        msg = "account_id and provider must be non-empty strict text"
        raise ValueError(msg)
    return f"vertebra:oauth-token-vault:v1\x00{account_id}\x00{provider}".encode()


def _provider_account_id(provider: str, issuer: str, subject: str) -> str:
    digest = hashlib.sha256(f"{provider}\x00{issuer}\x00{subject}".encode()).hexdigest()
    return f"oauth_{digest}"


def _needs_rotation(protector: SecretProtector, protected: ProtectedSecret) -> bool:
    return protected.key_version != protector.active_key_version
