# Security Policy, Guards, CSRF & Rate Limiting

`SecurityPlugin` installs layered security policy on an app: principals and security contexts, guards with JWT and JWKS verification, CSRF, rate limiting, security headers, session binding, access-token revocation, step-up, and WebSocket connect tokens.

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
