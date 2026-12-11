# Local Accounts, MFA, API Keys & Passkeys

`vertebra.framework.auth` stores first-party credentials: password accounts, TOTP MFA, API keys, linked OAuth accounts, and WebAuthn passkeys.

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

::: vertebra.framework.auth.passkeys.PasskeyStore
    options:
      heading_level: 4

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
        - drain_signups
        - pending_signup_count
