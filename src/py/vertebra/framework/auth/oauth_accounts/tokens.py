"""Serialization and authenticated metadata for the provider token vault."""

from datetime import UTC, datetime

import msgspec

from vertebra.framework.auth.oauth import ProviderTokenSet
from vertebra.framework.security.crypto import ProtectedSecret, SecretProtector
from vertebra.framework.security.revocation import (
    _aware_utc as aware_utc,
)
from vertebra.framework.security.revocation import (
    _is_strict_text as is_strict_text,
)
from vertebra.utils.serializers import decode_json, encode_json_sorted

__all__ = (
    "ProviderTokenReference",
    "StoredProviderTokens",
    "_needs_rotation",
    "decode_provider_tokens",
    "encode_provider_tokens",
)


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
            if not is_strict_text(value):
                msg = f"ProviderTokenReference.{label} must be non-empty strict text"
                raise ValueError(msg)
        if isinstance(self.version, bool) or self.version < 1:
            msg = "ProviderTokenReference.version must be a positive integer"
            raise ValueError(msg)
        if any(not is_strict_text(scope) for scope in self.scopes):
            msg = "ProviderTokenReference.scopes entries must be non-empty strict text"
            raise ValueError(msg)
        if self.expires_at is not None:
            expires_utc = aware_utc(self.expires_at)
            if expires_utc is not self.expires_at:
                msgspec.structs.force_setattr(self, "expires_at", expires_utc)
        if self.updated_at is not None:
            updated_utc = aware_utc(self.updated_at)
            if updated_utc is not self.updated_at:
                msgspec.structs.force_setattr(self, "updated_at", updated_utc)


class StoredProviderTokens(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Versioned AEAD-encrypted provider token envelope paired with secret-free metadata."""

    reference: ProviderTokenReference
    protected: ProtectedSecret

    def __repr__(self) -> str:
        """Return a redacted representation omitting encrypted token ciphertext and nonce."""
        return f"StoredProviderTokens(reference={self.reference!r}, key_version={self.protected.key_version!r})"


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


def _token_vault_aad(account_id: str, provider: str) -> bytes:
    if not is_strict_text(account_id) or not is_strict_text(provider):
        msg = "account_id and provider must be non-empty strict text"
        raise ValueError(msg)
    return f"vertebra:oauth-token-vault:v1\x00{account_id}\x00{provider}".encode()


def _needs_rotation(protector: SecretProtector, protected: ProtectedSecret) -> bool:
    return protected.key_version != protector.active_key_version
