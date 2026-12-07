---
okf_version: "0.2"
kind: task
flow_id: security-platform
task_id: t06
title: Account Flows, Purpose Tokens, Local Password Auth, RFC 6238 TOTP MFA, and API Keys
state: completed
commit: c8b44952
sources:
  - id: auth_init
    path: ../../../../../src/py/vertebra/framework/auth/__init__.py
  - id: email_base
    path: ../../../../../src/py/vertebra/framework/email/base.py
---

# t06: Account Flows, Purpose Tokens, Local Password Auth, RFC 6238 TOTP MFA, and API Keys

## Scope

Implement `#266` and `#268` first-party account lifecycle, password auth, TOTP MFA, and API keys[^auth_init][^email_base]:
- `src/py/vertebra/framework/auth/accounts.py`: `TokenPurpose`, `PurposeTokenCodec`, `PendingTokenIssue`, `TokenIssue`, `PurposeTokenProof`, `PurposeTokenDelivery`, `NotificationCommand` + `EmailService` bridge, typed outcomes/statuses, store protocols + memory stores, `RegistrationService`, `VerificationTokenService`, `RecoveryTokenService`, `PasswordChangeService`.
- `src/py/vertebra/framework/auth/local.py`: `PasswordPolicy`, `PasswordHasher` protocol, `ScryptPasswordHasher` (pure-stdlib memory-hard with constant-work `dummy_hash` & auto-rehash), `Argon2PasswordHasher` (lazy `argon2-cffi`), `LocalAccessToken`/`LocalAccessTokenIssuer`, `LocalBearerIdentityResolver` (with `AccessTokenRevocationStore` + `security_epoch`), `LocalAuthService`, `LocalAuthPlugin`.
- `src/py/vertebra/framework/auth/mfa.py`: pure-stdlib RFC 6238 `TOTPPolicy`, `PendingTOTPEnrollment`, `TOTPMethod` (monotonic `last_accepted_counter` replay protection), `TOTPProvisioningGrant`, `RecoveryCodePepper`/`Digest`/`Grant`, `MFAStore`/`MemoryMFAStore`, `MFAService`, `MFALoginService`/`MFALoginChallenge`/`MFALoginChallengeStore`/`MFARequired`.
- `src/py/vertebra/framework/auth/api_keys.py`: `APIKeyConfig`, `APIKeyCodec`, `IssuedAPIKey` (redacted `repr`), `APIKeyState`, `APIKeyStore`/`MemoryAPIKeyStore`, `APIKeyUsageSink`, `BufferedAPIKeyUsage`, `APIKeyService`, `create_api_key_mechanism(header_credential=True)`.

## Verification

- `uv run --no-sync pytest src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py -v`

[^auth_init]: `src/py/vertebra/framework/auth/__init__.py`
[^email_base]: `src/py/vertebra/framework/email/base.py`
