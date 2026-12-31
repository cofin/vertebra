"""OAuth account linking, unlinking, single-flight token refresh, and encrypted provider-token vault."""

from vertebra.framework.auth.oauth_accounts.memory import MemoryOAuthAccountStore
from vertebra.framework.auth.oauth_accounts.models import (
    LINK_PURPOSES,
    AccountLinkError,
    InvalidProviderGrantError,
    LinkedProviderAccount,
    OAuthAccountError,
    OAuthLinkProof,
    OAuthLinkPurpose,
    OAuthLoginOutcome,
    OAuthRevocationFailure,
    UnlinkOutcome,
    UnlinkStatus,
)
from vertebra.framework.auth.oauth_accounts.services import OAuthAccountService
from vertebra.framework.auth.oauth_accounts.stores import OAuthAccountStore, OAuthTokenClient
from vertebra.framework.auth.oauth_accounts.tokens import (
    ProviderTokenReference,
    StoredProviderTokens,
    decode_provider_tokens,
    encode_provider_tokens,
)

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
