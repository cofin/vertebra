# Identity, Local Accounts, Passkeys & OAuth

Vertebra ships first-party authentication building blocks in
`vertebra.framework.security` and `vertebra.framework.auth`: bound
server-side auth sessions (`SessionAuthMechanism`), local password accounts
(`LocalAuthService`), RFC 6238 TOTP MFA (`MFAService`/`MFALoginService`),
scoped API keys (`APIKeyService`), WebAuthn passkeys (`PasskeyPlugin`),
OAuth 2.1 / OIDC ceremonies (`OAuthPlugin`) with encrypted provider token
vaults (`OAuthAccountService`), single-use WebSocket connect tokens
(`WebSocketConnectTokenService`), and Apple / Android well-known association
manifests (`AppAssociationsPlugin`). `OAuthPlugin` closes its HTTP client on
`Vertebra.shutdown()`. `PasskeyPlugin` waits for in-flight passkey signup saves
on `Vertebra.shutdown()` and leaves the passkey store open, so close a store
that holds connections after the applications that share it have shut down. See [DI, Security & OpenAPI](../framework-features.md) for layered `auth=`
policies, DI-in-Guards, CSRF, security headers, and rate limiting.

| Page | What it covers |
| --- | --- |
| **[First-Party Auth Sessions](sessions.md)** | Issue bound server-side sessions after you verify a credential, and revoke them on logout or account changes. |
| **[Local Accounts, TOTP MFA & API Keys](accounts.md)** | Password accounts, verification and recovery tokens, TOTP second factors, and machine API keys, without an external identity provider. |
| **[Passkey registration and sign-in](passkeys.md)** | WebAuthn passkey ceremonies for browsers and native apps, and the store contract they run on. |
| **[OAuth and OpenID Connect](oauth.md)** | Sign users in through external OAuth 2.1 and OpenID Connect providers, and link those identities to local accounts with an encrypted token vault. |
| **[WebSocket Tokens & Native App Associations](native-apps.md)** | Two pieces that native WebView and mobile clients need: origin checks and single-use tokens for WebSocket connections, and the well-known files that link an app to your domain. |

Install the optional third-party packages needed for WebAuthn and OIDC signature verification directly:

=== "uv"

    ```bash
    uv add webauthn "pyjwt[crypto]" cryptography
    ```

=== "pip"

    ```bash
    pip install webauthn "pyjwt[crypto]" cryptography
    ```

=== "pdm"

    ```bash
    pdm add webauthn "pyjwt[crypto]" cryptography
    ```

=== "poetry"

    ```bash
    poetry add webauthn "pyjwt[crypto]" cryptography
    ```

When OpenTelemetry is installed, the OAuth and passkey counters record
bounded ceremony and outcome labels. Callback bodies, tokens, and account
identity stay out of those measurements.

[WebAuthn Level 3](https://www.w3.org/TR/webauthn-3/) ·
[OAuth for Native Apps](https://www.rfc-editor.org/rfc/rfc8252) ·
[Apple associated domains](https://developer.apple.com/documentation/xcode/supporting-associated-domains) ·
[Android Credential Manager prerequisites](https://developer.android.com/identity/credential-manager/prerequisites)
