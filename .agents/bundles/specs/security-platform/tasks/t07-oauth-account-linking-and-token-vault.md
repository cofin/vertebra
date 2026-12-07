---
okf_version: "0.2"
kind: task
flow_id: security-platform
task_id: t07
title: OAuth Token Retention, Refresh/Revoke, Account Linking, and Encrypted Token Vault
state: completed
commit: d46c0426
sources:
  - id: oauth
    path: ../../../../../src/py/vertebra/framework/auth/oauth.py
---

# t07: OAuth Token Retention, Refresh/Revoke, Account Linking, and Encrypted Token Vault

## Scope

Implement `#270` OAuth account linking, unlinking, and encrypted provider-token vault[^oauth]:
- Extend `src/py/vertebra/framework/auth/oauth.py` with `revocation_endpoint` on `OAuthEndpoints` (and OIDC discovery extraction), redacted `ProviderTokenSet` surfaced alongside `OAuthIdentity`, and `OAuthClient.refresh_token()` / `revoke_token()` helpers.
- Add `src/py/vertebra/framework/auth/oauth_accounts.py` with `LinkedProviderAccount`, `OAuthLoginOutcome`, `UnlinkStatus`/`UnlinkOutcome`, `ProviderTokenReference` (optimistic version CAS), `StoredProviderTokens`, `OAuthRevocationFailure`, `OAuthLinkProof`, `OAuthAccountStore`, `MemoryOAuthAccountStore` (encrypted with `SecretProtector`/`AESGCMSecretProtector`), and `OAuthAccountService` (login, link, scope upgrade, unlink with last-login-method protection & step-up proof, single-flight `refresh()`, upstream `revoke()` with retry staging).

## Verification

- `uv run --no-sync pytest src/py/tests/unit/framework/auth/test_oauth_accounts.py src/py/tests/unit/framework/auth/test_oauth.py -v`

[^oauth]: `src/py/vertebra/framework/auth/oauth.py`
