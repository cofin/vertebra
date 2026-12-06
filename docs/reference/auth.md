# Security, Passkeys, OAuth & App Associations

Authentication, authorization guards, CSRF and rate-limiting policies, WebAuthn passkeys, OAuth 2.1 / OIDC ceremonies, and Apple / Android well-known association plugins in `vertebra.framework.security` and `vertebra.framework.auth`. See [DI, Security & OpenAPI](../usage/framework-features.md) and [Passkeys, OAuth & App Associations](../usage/native-webview-identity.md) for usage guides.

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

::: vertebra.framework.auth.passkeys.PasskeyService
    options:
      heading_level: 3
      members:
        - begin_registration
        - finish_registration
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
