# Security, Identity, Passkeys & OAuth

`vertebra.framework.security` and `vertebra.framework.auth` provide authentication, layered security policy, guards, rotating refresh tokens, local accounts, WebAuthn passkeys, OAuth 2.1 / OpenID Connect, and Apple and Android app associations. See [DI, Security & OpenAPI](../../usage/framework-features.md) and [Identity, Local Accounts, Passkeys & OAuth](../../usage/native-webview-identity/index.md) for usage guides.

| Page | Responsibility |
| --- | --- |
| **[Security Policy, Guards, CSRF & Rate Limiting](policy.md)** | Install `SecurityPlugin`, define principals and guards, verify JWTs against JWKS, and configure CSRF, rate limiting, security headers, session binding, revocation, step-up, and WebSocket connect tokens. |
| **[Refresh Tokens & Cookie JWT Auth](tokens.md)** | Issue access and refresh token pairs, rotate refresh tokens, and deliver them as Bearer tokens or cookies. |
| **[Local Accounts, MFA, API Keys & Passkeys](accounts.md)** | Register and sign in local accounts, enroll TOTP MFA, issue API keys, link OAuth accounts, and run WebAuthn passkey registration, signup, and authentication ceremonies. |
| **[OAuth 2.1, OpenID Connect & App Associations](oauth.md)** | Run OAuth 2.1 / OIDC authorization-code ceremonies, refresh and revoke provider tokens, and serve Apple and Android app association files. |
