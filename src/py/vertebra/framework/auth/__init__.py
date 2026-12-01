"""Optional browser and native application authentication helpers and plugins."""

from __future__ import annotations

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.framework.auth.associations import (
        AndroidAppAssociation,
        AppAssociations,
        AppAssociationsPlugin,
        AppleAppAssociation,
        mount_app_associations,
    )
    from vertebra.framework.auth.oauth import (
        MemoryOAuthTransactionStore,
        OAuthAuthorization,
        OAuthCallback,
        OAuthClient,
        OAuthCompletion,
        OAuthContext,
        OAuthEndpoints,
        OAuthError,
        OAuthIdentity,
        OAuthNativeRequest,
        OAuthPlugin,
        OAuthProvider,
        OAuthTransaction,
        OAuthTransactionBinding,
        OAuthTransactionStore,
    )
    from vertebra.framework.auth.passkeys import (
        PasskeyAssertion,
        PasskeyAssertionResponse,
        PasskeyAuthenticationStart,
        PasskeyChallenge,
        PasskeyConfig,
        PasskeyCredential,
        PasskeyError,
        PasskeyMemoryStore,
        PasskeyPlugin,
        PasskeyRegistrationCredential,
        PasskeyRegistrationResponse,
        PasskeyRegistrationStart,
        PasskeyService,
        PasskeyStore,
    )

__all__ = (
    "AndroidAppAssociation",
    "AppAssociations",
    "AppAssociationsPlugin",
    "AppleAppAssociation",
    "MemoryOAuthTransactionStore",
    "OAuthAuthorization",
    "OAuthCallback",
    "OAuthClient",
    "OAuthCompletion",
    "OAuthContext",
    "OAuthEndpoints",
    "OAuthError",
    "OAuthIdentity",
    "OAuthNativeRequest",
    "OAuthPlugin",
    "OAuthProvider",
    "OAuthTransaction",
    "OAuthTransactionBinding",
    "OAuthTransactionStore",
    "PasskeyAssertion",
    "PasskeyAssertionResponse",
    "PasskeyAuthenticationStart",
    "PasskeyChallenge",
    "PasskeyConfig",
    "PasskeyCredential",
    "PasskeyError",
    "PasskeyMemoryStore",
    "PasskeyPlugin",
    "PasskeyRegistrationCredential",
    "PasskeyRegistrationResponse",
    "PasskeyRegistrationStart",
    "PasskeyService",
    "PasskeyStore",
    "mount_app_associations",
)

__lazy_modules__ = [
    "vertebra.framework.auth.associations",
    "vertebra.framework.auth.oauth",
    "vertebra.framework.auth.passkeys",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "AndroidAppAssociation": ("vertebra.framework.auth.associations", "AndroidAppAssociation"),
    "AppAssociations": ("vertebra.framework.auth.associations", "AppAssociations"),
    "AppAssociationsPlugin": ("vertebra.framework.auth.associations", "AppAssociationsPlugin"),
    "AppleAppAssociation": ("vertebra.framework.auth.associations", "AppleAppAssociation"),
    "mount_app_associations": ("vertebra.framework.auth.associations", "mount_app_associations"),
    "MemoryOAuthTransactionStore": ("vertebra.framework.auth.oauth", "MemoryOAuthTransactionStore"),
    "OAuthAuthorization": ("vertebra.framework.auth.oauth", "OAuthAuthorization"),
    "OAuthCallback": ("vertebra.framework.auth.oauth", "OAuthCallback"),
    "OAuthClient": ("vertebra.framework.auth.oauth", "OAuthClient"),
    "OAuthCompletion": ("vertebra.framework.auth.oauth", "OAuthCompletion"),
    "OAuthContext": ("vertebra.framework.auth.oauth", "OAuthContext"),
    "OAuthEndpoints": ("vertebra.framework.auth.oauth", "OAuthEndpoints"),
    "OAuthError": ("vertebra.framework.auth.oauth", "OAuthError"),
    "OAuthIdentity": ("vertebra.framework.auth.oauth", "OAuthIdentity"),
    "OAuthNativeRequest": ("vertebra.framework.auth.oauth", "OAuthNativeRequest"),
    "OAuthPlugin": ("vertebra.framework.auth.oauth", "OAuthPlugin"),
    "OAuthProvider": ("vertebra.framework.auth.oauth", "OAuthProvider"),
    "OAuthTransaction": ("vertebra.framework.auth.oauth", "OAuthTransaction"),
    "OAuthTransactionBinding": ("vertebra.framework.auth.oauth", "OAuthTransactionBinding"),
    "OAuthTransactionStore": ("vertebra.framework.auth.oauth", "OAuthTransactionStore"),
    "PasskeyAssertion": ("vertebra.framework.auth.passkeys", "PasskeyAssertion"),
    "PasskeyAssertionResponse": ("vertebra.framework.auth.passkeys", "PasskeyAssertionResponse"),
    "PasskeyAuthenticationStart": ("vertebra.framework.auth.passkeys", "PasskeyAuthenticationStart"),
    "PasskeyChallenge": ("vertebra.framework.auth.passkeys", "PasskeyChallenge"),
    "PasskeyConfig": ("vertebra.framework.auth.passkeys", "PasskeyConfig"),
    "PasskeyCredential": ("vertebra.framework.auth.passkeys", "PasskeyCredential"),
    "PasskeyError": ("vertebra.framework.auth.passkeys", "PasskeyError"),
    "PasskeyMemoryStore": ("vertebra.framework.auth.passkeys", "PasskeyMemoryStore"),
    "PasskeyPlugin": ("vertebra.framework.auth.passkeys", "PasskeyPlugin"),
    "PasskeyRegistrationCredential": ("vertebra.framework.auth.passkeys", "PasskeyRegistrationCredential"),
    "PasskeyRegistrationResponse": ("vertebra.framework.auth.passkeys", "PasskeyRegistrationResponse"),
    "PasskeyRegistrationStart": ("vertebra.framework.auth.passkeys", "PasskeyRegistrationStart"),
    "PasskeyService": ("vertebra.framework.auth.passkeys", "PasskeyService"),
    "PasskeyStore": ("vertebra.framework.auth.passkeys", "PasskeyStore"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
