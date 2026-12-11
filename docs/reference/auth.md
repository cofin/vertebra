# Security, Identity, Passkeys & OAuth

Authentication, layered policies, authorization guards, first-party sessions, rotating refresh tokens and cookie/Bearer JWT auth, CSRF, security headers, rate limiting, revocation, step-up, local accounts, TOTP MFA, API keys, WebAuthn passkeys, OAuth 2.1 / OIDC ceremonies, WebSocket connect tokens, and Apple / Android well-known association plugins in `vertebra.framework.security` and `vertebra.framework.auth`. See [DI, Security & OpenAPI](../usage/framework-features.md) and [Identity, Local Accounts, Passkeys & OAuth](../usage/native-webview-identity.md) for usage guides.

## Security Policy, Guards, CSRF & Rate Limiting

::: vertebra.framework.security.Principal
    options:
      heading_level: 4
      members: false

::: vertebra.framework.security.SecurityContext
    options:
      heading_level: 4
      members: false

::: vertebra.framework.security.SecurityConfig
    options:
      heading_level: 4
      members: false

::: vertebra.framework.security.SecurityPlugin
    options:
      heading_level: 3

::: vertebra.framework.security.Guard
    options:
      heading_level: 3

::: vertebra.framework.security.JWTAuthGuard
    options:
      heading_level: 4
      members: false

::: vertebra.framework.security.JWKSConfig
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.JWKSVerifier
    options:
      heading_level: 4
      members: false

::: vertebra.framework.security.CsrfConfig
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.CsrfMiddleware
    options:
      heading_level: 4
      members: false

::: vertebra.framework.security.RateLimitConfig
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.RateLimitGuard
    options:
      heading_level: 4
      members: false

::: vertebra.framework.security.AuthorizationSnapshot
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.SecureController
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.PublicController
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.SecurityHeadersConfig
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.ContentSecurityPolicy
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.SessionAuthMechanism
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.SessionBindingConfig
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.AccessTokenRevocationStore
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.StepUpService
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.WebSocketConnectTokenService
    options:
      heading_level: 4
      members: false
      summary: false

## Refresh Tokens & Cookie JWT Auth

::: vertebra.framework.security.refresh_tokens.RefreshTokenConfig
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.refresh_tokens.TokenCookieConfig
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.refresh_tokens.TokenPair
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.refresh_tokens.RefreshTokenService
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.refresh_tokens.TokenPairService
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.refresh_tokens.TokenDelivery
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.refresh_tokens.CookieTokenResponse
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.refresh_tokens.RefreshTokenRequest
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.refresh_tokens.TokenErrorResponse
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.security.TokenRouteConfig
    options:
      heading_level: 4
      members: false
      summary: false

## Local Accounts, MFA, API Keys & OAuth Vault

::: vertebra.framework.auth.local.LocalAuthService
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.auth.local.LocalAuthPlugin
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.auth.mfa.MFAService
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.auth.mfa.MFALoginService
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.auth.api_keys.APIKeyService
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.auth.oauth_accounts.OAuthAccountService
    options:
      heading_level: 4
      members: false
      summary: false

## Passkeys (WebAuthn)

::: vertebra.framework.auth.passkeys.PasskeyConfig
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.auth.passkeys.PasskeyPlugin
    options:
      heading_level: 4
      members: false

::: vertebra.framework.auth.passkeys.PasskeySignupResult
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.auth.passkeys.PasskeyService
    options:
      heading_level: 3
      members:
        - begin_registration
        - finish_registration
        - begin_signup
        - finish_signup
        - begin_authentication
        - finish_authentication

## OAuth 2.1 & OpenID Connect

::: vertebra.framework.auth.oauth.OAuthProvider
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.auth.oauth.OAuthContext
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.auth.oauth.OAuthIdentity
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.auth.oauth.OAuthPlugin
    options:
      heading_level: 4
      members: false

::: vertebra.framework.auth.oauth.OAuthClient
    options:
      heading_level: 3
      members:
        - begin
        - complete
        - exchange_handoff
        - refresh_token
        - revoke_token
        - aclose

## Apple & Android App Associations

::: vertebra.framework.auth.associations.AppleAppAssociation
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.auth.associations.AndroidAppAssociation
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.auth.associations.AppAssociations
    options:
      heading_level: 4
      members: false

::: vertebra.framework.auth.associations.AppAssociationsPlugin
    options:
      heading_level: 4
      members: false
