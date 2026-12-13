---
type: Task
id: "ch06:t15"
chapter_id: ch06-monolith-rewrites
title: "Extract framework/auth/accounts/{stores,memory}.py from accounts/services.py"
description: "Extract store protocols into framework/auth/accounts/stores.py and in-memory stores into framework/auth/accounts/memory.py, leaving only the four lifecycle services in services.py."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t14"
read_set:
  - "src/py/vertebra/framework/auth/accounts/services.py::AccountLookup"
  - "src/py/vertebra/framework/auth/accounts/services.py::MemoryAccountStore"
  - "src/py/vertebra/framework/auth/accounts/services.py::RegistrationService"
files:
  - src/py/vertebra/framework/auth/accounts/stores.py
  - src/py/vertebra/framework/auth/accounts/memory.py
  - src/py/vertebra/framework/auth/accounts/services.py
  - src/py/vertebra/framework/auth/accounts/__init__.py
tests:
  - src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py
estimated_loc: 230
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: auth-accounts
    resource: "repo:src/py/vertebra/framework/auth/accounts.py::MemoryAccountStore"
    title: "Account store protocols, memory stores, and lifecycle services"
tags:
  - refactoring
  - python
  - auth
  - modularity
---

# Task ch06:t15 — Extract framework/auth/accounts/{stores,memory}.py from accounts/services.py

## Objective & Scope Boundary

Complete the 5-submodule `src/py/vertebra/framework/auth/accounts/` layout by extracting store protocols into `stores.py` and in-memory implementations into `memory.py`, leaving only the four lifecycle services and their async helpers in `services.py`[^auth-accounts].

## Bounded Read Manifest

- `src/py/vertebra/framework/auth/accounts/services.py::AccountLookup` — six store `Protocol` definitions (`AccountLookup`, `RegistrationStore`, `VerificationTokenStore`, `RecoveryTokenStore`, `PasswordCredentialStore`, `LoginMethodStore`).
- `src/py/vertebra/framework/auth/accounts/services.py::MemoryAccountStore` — `MemoryPurposeTokenStore` and `MemoryAccountStore`.
- `src/py/vertebra/framework/auth/accounts/services.py::RegistrationService` — `RegistrationService`, `VerificationTokenService`, `RecoveryTokenService`, `PasswordChangeService`, and service helpers (`_hash_password`, `_check_rate_limit`, `_dispatch_notification`, `_invoke_session_revocation`).

## Contracts & Edge Cases

- `src/py/vertebra/framework/auth/accounts/stores.py`:
  - Own `AccountLookup`, `RegistrationStore`, `VerificationTokenStore`, `RecoveryTokenStore`, `PasswordCredentialStore`, and `LoginMethodStore` with sorted `__all__` tuple.
- `src/py/vertebra/framework/auth/accounts/memory.py`:
  - Own `MemoryPurposeTokenStore` and `MemoryAccountStore` importing models, tokens, and store protocols cleanly, with sorted `__all__` tuple.
- `src/py/vertebra/framework/auth/accounts/services.py`:
  - Own `RegistrationService`, `VerificationTokenService`, `RecoveryTokenService`, `PasswordChangeService`, and their private helpers, with sorted `__all__` tuple.
- `src/py/vertebra/framework/auth/accounts/__init__.py`:
  - Re-export all 47 public symbols from `models`, `tokens`, `stores`, `memory`, and `services`.
- Zero inline `#` comments across all four files.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Submodule layout | Verify `models.py`, `tokens.py`, `stores.py`, `memory.py`, `services.py`, `__init__.py` exist | Acyclic import graph (`models` -> `tokens` -> `stores` -> `memory` / `services`) |
| Full local accounts suite | Run `test_local_accounts_mfa_api_keys.py` | All tests pass |
| Static checks | Run `ruff check`, `mypy`, and `pyright` on `framework/auth/accounts/` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/auth/accounts/
uv run --no-sync mypy src/py/vertebra/framework/auth/accounts/
uv run --no-sync pyright src/py/vertebra/framework/auth/accounts/
uv run --no-sync pytest src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py -q --tb=short
```

## Acceptance Criteria

- `framework/auth/accounts/` exposes the exact 5-submodule layout (`models.py`, `tokens.py`, `stores.py`, `memory.py`, `services.py`) plus `__init__.py`.
- All 47 public symbols remain exported from `vertebra.framework.auth.accounts`.
- `ruff`, `mypy`, `pyright`, and `test_local_accounts_mfa_api_keys.py` pass.
