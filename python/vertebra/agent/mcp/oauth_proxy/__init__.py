"""Interactive OAuth 2.1 proxy, OIDC discovery proxy, RFC 7662 introspection, and client PKCE provider."""

from typing import TYPE_CHECKING

from vertebra.agent.lazy import agent_lazy_exports

if TYPE_CHECKING:
    from vertebra.agent.mcp.oauth_proxy.models import (
        PKCE_METHOD_S256,
        OAuthProxyConfig,
        OAuthTokenSet,
        OIDCDiscoveryDocument,
        OIDCProxyConfig,
        PKCEAuthorizationRequest,
        RegisteredOAuthClient,
        derive_pkce_challenge,
        generate_pkce_verifier,
        verify_pkce_s256,
    )
    from vertebra.agent.mcp.oauth_proxy.oidc import OIDCProxy
    from vertebra.agent.mcp.oauth_proxy.proxy import OAuthProxy
    from vertebra.agent.mcp.oauth_proxy.verifiers import (
        DEFAULT_GOOGLE_TOKENINFO_ENDPOINT,
        IntrospectionTokenVerifier,
        OAuthPKCETokenProvider,
        TokenInfoVerifier,
    )

__all__ = (
    "DEFAULT_GOOGLE_TOKENINFO_ENDPOINT",
    "PKCE_METHOD_S256",
    "IntrospectionTokenVerifier",
    "OAuthPKCETokenProvider",
    "OAuthProxy",
    "OAuthProxyConfig",
    "OAuthTokenSet",
    "OIDCDiscoveryDocument",
    "OIDCProxy",
    "OIDCProxyConfig",
    "PKCEAuthorizationRequest",
    "RegisteredOAuthClient",
    "TokenInfoVerifier",
    "derive_pkce_challenge",
    "generate_pkce_verifier",
    "verify_pkce_s256",
)

__lazy_modules__ = (
    "vertebra.agent.mcp.oauth_proxy.models",
    "vertebra.agent.mcp.oauth_proxy.oidc",
    "vertebra.agent.mcp.oauth_proxy.proxy",
    "vertebra.agent.mcp.oauth_proxy.verifiers",
)

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "DEFAULT_GOOGLE_TOKENINFO_ENDPOINT": (
        "vertebra.agent.mcp.oauth_proxy.verifiers",
        "DEFAULT_GOOGLE_TOKENINFO_ENDPOINT",
    ),
    "PKCE_METHOD_S256": ("vertebra.agent.mcp.oauth_proxy.models", "PKCE_METHOD_S256"),
    "IntrospectionTokenVerifier": ("vertebra.agent.mcp.oauth_proxy.verifiers", "IntrospectionTokenVerifier"),
    "OAuthPKCETokenProvider": ("vertebra.agent.mcp.oauth_proxy.verifiers", "OAuthPKCETokenProvider"),
    "OAuthProxy": ("vertebra.agent.mcp.oauth_proxy.proxy", "OAuthProxy"),
    "OAuthProxyConfig": ("vertebra.agent.mcp.oauth_proxy.models", "OAuthProxyConfig"),
    "OAuthTokenSet": ("vertebra.agent.mcp.oauth_proxy.models", "OAuthTokenSet"),
    "OIDCDiscoveryDocument": ("vertebra.agent.mcp.oauth_proxy.models", "OIDCDiscoveryDocument"),
    "OIDCProxy": ("vertebra.agent.mcp.oauth_proxy.oidc", "OIDCProxy"),
    "OIDCProxyConfig": ("vertebra.agent.mcp.oauth_proxy.models", "OIDCProxyConfig"),
    "PKCEAuthorizationRequest": ("vertebra.agent.mcp.oauth_proxy.models", "PKCEAuthorizationRequest"),
    "RegisteredOAuthClient": ("vertebra.agent.mcp.oauth_proxy.models", "RegisteredOAuthClient"),
    "TokenInfoVerifier": ("vertebra.agent.mcp.oauth_proxy.verifiers", "TokenInfoVerifier"),
    "derive_pkce_challenge": ("vertebra.agent.mcp.oauth_proxy.models", "derive_pkce_challenge"),
    "generate_pkce_verifier": ("vertebra.agent.mcp.oauth_proxy.models", "generate_pkce_verifier"),
    "verify_pkce_s256": ("vertebra.agent.mcp.oauth_proxy.models", "verify_pkce_s256"),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORT_MAP)
