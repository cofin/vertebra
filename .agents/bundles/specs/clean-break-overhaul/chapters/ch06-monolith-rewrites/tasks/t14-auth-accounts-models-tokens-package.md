---
type: Task
id: "ch06:t14"
chapter_id: ch06-monolith-rewrites
title: "Convert framework/auth/accounts.py into accounts/{__init__,models,tokens,services}.py"
description: "Convert framework/auth/accounts.py into a same-name package by extracting models and token codec submodules while keeping all 47 public vertebra.framework.auth.accounts exports intact."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t01"
read_set:
  - "src/py/vertebra/framework/auth/accounts.py:45-105"
  - "src/py/vertebra/framework/auth/accounts.py:103-520"
  - "src/py/vertebra/framework/auth/accounts.py:519-855"
  - "src/py/vertebra/framework/auth/accounts.py:2292-2502"
files:
  - src/py/vertebra/framework/auth/accounts.py
  - src/py/vertebra/framework/auth/accounts/__init__.py
  - src/py/vertebra/framework/auth/accounts/models.py
  - src/py/vertebra/framework/auth/accounts/tokens.py
  - src/py/vertebra/framework/auth/accounts/services.py
tests:
  - src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py
estimated_loc: 240
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: auth-accounts
    resource: "repo:src/py/vertebra/framework/auth/accounts.py::RegistrationService"
    title: "Local account lifecycle monolith"
tags:
  - refactoring
  - python
  - auth
  - modularity
---

# Task ch06:t14 — Convert framework/auth/accounts.py into accounts/{__init__,models,tokens,services}.py

## Objective & Scope Boundary

Convert `src/py/vertebra/framework/auth/accounts.py` into a same-name package `src/py/vertebra/framework/auth/accounts/` by extracting `models.py` and `tokens.py`, placing stores/memory/services temporarily in `services.py` (split further in `ch06:t15`), re-exporting all 47 public symbols from `__init__.py`, and deleting `accounts.py`[^auth-accounts]. Preserve all `ch02` struct GC flags and `ch05` deduplicated auth timestamp, strict-text, and security-epoch helpers in `framework/auth/_common.py`, while imports the base64url helpers from `auth._common` directly from `accounts.py` into `accounts/tokens.py`. Runs after `ch06:t01` (transitively after `ch06:t30` and `ch06:t31`) because `src/py/vertebra/framework/auth/accounts.py:24` imports `vertebra.framework.email.base`, eagerly loading `email/__init__.py` (`email.ses` and `queues.service`).

## Bounded Read Manifest

- `src/py/vertebra/framework/auth/accounts.py:45-105` — `__all__` (47 public symbols) and module constants.
- `src/py/vertebra/framework/auth/accounts.py:103-520` — enums, errors, `normalize_identifier`, password policy/hasher types, lifecycle outcomes, `LocalAccountState`, `LoginMethod`, `PasswordCredentialState`, `PasswordReauthenticationProof`.
- `src/py/vertebra/framework/auth/accounts.py:519-855` — `PendingTokenIssue`, `TokenIssue`, `PurposeTokenProof`, `NotificationCommand`, `PurposeTokenDelivery`, `PurposeTokenCodec`.
- `src/py/vertebra/framework/auth/accounts.py:2292-2502` — token constants (`_BASE64URL_CHARS`, `_LOOPBACK_HOSTS`, `_DIGEST_BYTES`, `_LOOKUP_BYTES`, `_SECRET_BYTES`, `_DEFAULT_NOTIFICATION_SUBJECTS`), `_StoredPurposeToken`, local `_encode_b64url`/`_decode_b64url` and token URL helpers, and service helpers (post-`ch05` dedup).

## Contracts & Edge Cases

- `src/py/vertebra/framework/auth/accounts/models.py`:
  - Import `aware_utc`, `is_strict_text`, and `valid_security_epoch` from `vertebra.framework.auth._common` (landed by `ch05:t21`).
  - Own `DEFAULT_REAUTHENTICATION_TTL`, `DEFAULT_TOKEN_ATTEMPTS`, all status/mode/purpose/violation enums, `PasswordHashingUnavailableError`, `PurposeTokenGenerationError`, `normalize_identifier`, `PasswordPolicyDecision`, `PasswordPolicy`, `PasswordVerificationResult`, `PasswordHasher`, `LifecycleAccepted`, `InvalidInvitation`, `LifecycleRejected`, `_LocalAccountStateBase`, `LocalAccountState`, `LoginMethod`, `PasswordCredentialState`, `PasswordReauthenticationProof`, and all outcome structs.
- `src/py/vertebra/framework/auth/accounts/tokens.py`:
  - Own imports the base64url helpers from `auth._common` moved directly from `accounts.py` (matching `ch05:t21`, which keeps base64url helpers local to `accounts.py` rather than exporting them from `framework/auth/_common.py`).
  - Import `aware_utc`, `is_strict_text`, and `valid_security_epoch` (called by `TokenIssue.__post_init__` at `src/py/vertebra/framework/auth/accounts.py:572`) from `vertebra.framework.auth._common`; do not import unused `utc_now` or `MAX_SECURITY_EPOCH` into `tokens.py` (used in `services.py` only).
  - Own `PendingTokenIssue`, `TokenIssue`, `PurposeTokenProof`, `NotificationCommand`, `PurposeTokenDelivery`, `PurposeTokenCodec`, `_StoredPurposeToken`, token constants (`_LOOPBACK_HOSTS`, `_DIGEST_BYTES`, `_LOOKUP_BYTES`, `_SECRET_BYTES`, `_MINIMUM_PEPPER_BYTES`, `_MAXIMUM_TOKEN_ATTEMPTS`, `_MAXIMUM_CONTEXT_TEXT`, `_PURPOSE_TOKEN_DOMAIN`, `_DUMMY_LOOKUP`, `_DUMMY_SECRET`, `_DEFAULT_NOTIFICATION_SUBJECTS`), and token-specific validation/URL helpers (`_is_strict_context_text`, `_valid_token_id`, `_validate_token_issue_fields`, `_approved_return_url`, `_append_token_query`).
- `src/py/vertebra/framework/auth/accounts/services.py`:
  - Import `MAX_SECURITY_EPOCH`, `aware_utc`, `is_strict_text`, `utc_now`, and `valid_security_epoch` from `vertebra.framework.auth._common` and hold store protocols, in-memory stores, and the four lifecycle services until `ch06:t15` splits `stores.py` and `memory.py`.
- `src/py/vertebra/framework/auth/accounts/__init__.py`:
  - Export the exact sorted 47-item `__all__` tuple from `models`, `tokens`, and `services`.
- Delete `src/py/vertebra/framework/auth/accounts.py`. Zero inline `#` comments.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Public export parity | Compare `set(vertebra.framework.auth.accounts.__all__)` against all 47 expected symbols | Exact match, zero missing or extra symbols |
| Local account lifecycle suite | Run `test_local_accounts_mfa_api_keys.py` | All registration, verification, recovery, password-change, and MFA tests pass |
| Static checks | Run `ruff check`, `mypy`, and `pyright` on `src/py/vertebra/framework/auth/accounts/` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/auth/accounts/
uv run --no-sync mypy src/py/vertebra/framework/auth/accounts/
uv run --no-sync pyright src/py/vertebra/framework/auth/accounts/
uv run --no-sync pytest src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py -q --tb=short
```

## Acceptance Criteria

- `framework/auth/accounts.py` is deleted and replaced by `framework/auth/accounts/{__init__,models,tokens,services}.py`.
- All 47 public symbols resolve from `vertebra.framework.auth.accounts` and `vertebra.framework.auth`.
- `ruff`, `mypy`, `pyright`, and `test_local_accounts_mfa_api_keys.py` pass.

Use the shared helpers in `auth._common`. Update `test_di_provider.py` to import the internal account state from `accounts.models`.
