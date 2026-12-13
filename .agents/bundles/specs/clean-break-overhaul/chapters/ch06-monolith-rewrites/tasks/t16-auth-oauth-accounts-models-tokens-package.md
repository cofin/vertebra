---
type: Task
id: "ch06:t16"
chapter_id: ch06-monolith-rewrites
title: "Convert framework/auth/oauth_accounts.py into oauth_accounts/{__init__,models,tokens,services}.py"
description: "Convert framework/auth/oauth_accounts.py into a same-name package (preserving existing framework/auth/oauth.py without shadowing) by extracting models and token vault encoding into submodules."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/framework/auth/oauth_accounts.py:30-190"
  - "src/py/vertebra/framework/auth/oauth_accounts.py:190-400"
  - "src/py/vertebra/framework/auth/oauth_accounts.py:1655-1706"
files:
  - src/py/vertebra/framework/auth/oauth_accounts.py
  - src/py/vertebra/framework/auth/oauth_accounts/__init__.py
  - src/py/vertebra/framework/auth/oauth_accounts/models.py
  - src/py/vertebra/framework/auth/oauth_accounts/tokens.py
  - src/py/vertebra/framework/auth/oauth_accounts/services.py
tests:
  - src/py/tests/unit/framework/auth/test_oauth_accounts.py
estimated_loc: 210
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: auth-oauth-accounts
    resource: "repo:src/py/vertebra/framework/auth/oauth_accounts.py::OAuthAccountService"
    title: "OAuth account linking and provider token vault monolith"
  - id: auth-oauth
    resource: "repo:src/py/vertebra/framework/auth/oauth.py::OAuthClient"
    title: "Existing OAuth client module that must not be shadowed"
tags:
  - refactoring
  - python
  - auth
  - modularity
---

# Task ch06:t16 — Convert framework/auth/oauth_accounts.py into oauth_accounts/{__init__,models,tokens,services}.py

## Objective & Scope Boundary

Convert `src/py/vertebra/framework/auth/oauth_accounts.py` into a same-name package `src/py/vertebra/framework/auth/oauth_accounts/` by extracting `models.py` and `tokens.py`, placing protocols, in-memory store, and service temporarily in `services.py` (split further in `ch06:t17`), re-exporting all 19 public symbols from `__init__.py`, and deleting `oauth_accounts.py`[^auth-oauth-accounts]. Do NOT create a `framework/auth/oauth/` directory because `src/py/vertebra/framework/auth/oauth.py` already owns OAuth2/OIDC client flows (`OAuthClient`, `OAuthPlugin`)[^auth-oauth]. Reuse `ch05` deduplicated auth timestamp/validation helpers.

## Bounded Read Manifest

- `src/py/vertebra/framework/auth/oauth_accounts.py:30-190` — `__all__` (19 symbols), `LINK_PURPOSES`, `OAuthLinkPurpose`, errors, `UnlinkStatus`, `LinkedProviderAccount`, `OAuthLoginOutcome`, `UnlinkOutcome`, `ProviderTokenReference`.
- `src/py/vertebra/framework/auth/oauth_accounts.py:190-400` — `StoredProviderTokens`, `OAuthRevocationFailure`, `OAuthLinkProof`, `encode_provider_tokens`, `decode_provider_tokens`.
- `src/py/vertebra/framework/auth/oauth_accounts.py:1655-1706` — `_RefreshLockEntry` and private validation/AAD/rotation helpers.

## Contracts & Edge Cases

- `src/py/vertebra/framework/auth/oauth_accounts/models.py`:
  - Own `LINK_PURPOSES`, `OAuthLinkPurpose`, `OAuthAccountError`, `AccountLinkError`, `UnlinkStatus`, `LinkedProviderAccount`, `OAuthLoginOutcome`, `UnlinkOutcome`, `OAuthRevocationFailure`, `OAuthLinkProof`, `_is_valid_link_purpose`, `_provider_account_id`, and `InvalidProviderGrantError` re-export from `vertebra.framework.auth.oauth`.
- `src/py/vertebra/framework/auth/oauth_accounts/tokens.py`:
  - Own `ProviderTokenReference`, `StoredProviderTokens`, `encode_provider_tokens`, `decode_provider_tokens`, `_token_vault_aad`, and `_needs_rotation`.
- `src/py/vertebra/framework/auth/oauth_accounts/services.py`:
  - Hold `OAuthTokenClient`, `OAuthAccountStore`, `MemoryOAuthAccountStore`, `OAuthAccountService`, and `_RefreshLockEntry` until `ch06:t17` extracts `stores.py` and `memory.py`.
- `src/py/vertebra/framework/auth/oauth_accounts/__init__.py`:
  - Re-export all 19 symbols matching the existing sorted `__all__` tuple.
- Delete `src/py/vertebra/framework/auth/oauth_accounts.py` and leave `src/py/vertebra/framework/auth/oauth.py` untouched. Zero inline `#` comments.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| No shadowing of `framework.auth.oauth` | Import `OAuthClient` from `vertebra.framework.auth.oauth` and `OAuthAccountService` from `vertebra.framework.auth.oauth_accounts` | Both packages import cleanly without conflict |
| OAuth accounts suite | Run `test_oauth_accounts.py` | All linking, vault encryption, refresh, and unlink tests pass |
| Static checks | Run `ruff check`, `mypy`, and `pyright` on `framework/auth/oauth_accounts/` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/auth/oauth_accounts/
uv run --no-sync mypy src/py/vertebra/framework/auth/oauth_accounts/
uv run --no-sync pyright src/py/vertebra/framework/auth/oauth_accounts/
uv run --no-sync pytest src/py/tests/unit/framework/auth/test_oauth_accounts.py -q --tb=short
```

## Acceptance Criteria

- `framework/auth/oauth_accounts.py` is deleted and replaced by `framework/auth/oauth_accounts/{__init__,models,tokens,services}.py`.
- `framework/auth/oauth.py` remains untouched and unshadowed.
- All 19 public symbols resolve from `vertebra.framework.auth.oauth_accounts` and `test_oauth_accounts.py` passes.
