---
type: Task
id: "ch06:t17"
chapter_id: ch06-monolith-rewrites
title: "Extract framework/auth/oauth_accounts/{stores,memory}.py from oauth_accounts/services.py"
description: "Extract OAuthTokenClient and OAuthAccountStore into stores.py and MemoryOAuthAccountStore into memory.py, leaving OAuthAccountService in services.py."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t16"
read_set:
  - "src/py/vertebra/framework/auth/oauth_accounts/services.py::OAuthAccountStore"
  - "src/py/vertebra/framework/auth/oauth_accounts/services.py::MemoryOAuthAccountStore"
  - "src/py/vertebra/framework/auth/oauth_accounts/services.py::OAuthAccountService"
files:
  - src/py/vertebra/framework/auth/oauth_accounts/stores.py
  - src/py/vertebra/framework/auth/oauth_accounts/memory.py
  - src/py/vertebra/framework/auth/oauth_accounts/services.py
  - src/py/vertebra/framework/auth/oauth_accounts/__init__.py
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
    resource: "repo:src/py/vertebra/framework/auth/oauth_accounts.py::MemoryOAuthAccountStore"
    title: "OAuth account store protocols, memory store, and service"
tags:
  - refactoring
  - python
  - auth
  - modularity
---

# Task ch06:t17 — Extract framework/auth/oauth_accounts/{stores,memory}.py from oauth_accounts/services.py

## Objective & Scope Boundary

Complete the 5-submodule `src/py/vertebra/framework/auth/oauth_accounts/` layout mirroring `framework/auth/accounts/` by extracting `stores.py` and `memory.py` out of `services.py`[^auth-oauth-accounts].

## Bounded Read Manifest

- `src/py/vertebra/framework/auth/oauth_accounts/services.py::OAuthAccountStore` — `OAuthTokenClient` and `OAuthAccountStore` protocol definitions.
- `src/py/vertebra/framework/auth/oauth_accounts/services.py::MemoryOAuthAccountStore` — `MemoryOAuthAccountStore`.
- `src/py/vertebra/framework/auth/oauth_accounts/services.py::OAuthAccountService` — `OAuthAccountService` and `_RefreshLockEntry`.

## Contracts & Edge Cases

- `src/py/vertebra/framework/auth/oauth_accounts/stores.py`:
  - Own `OAuthTokenClient` and `OAuthAccountStore` with sorted `__all__` tuple.
- `src/py/vertebra/framework/auth/oauth_accounts/memory.py`:
  - Own `MemoryOAuthAccountStore` with sorted `__all__` tuple.
- `src/py/vertebra/framework/auth/oauth_accounts/services.py`:
  - Own `OAuthAccountService` and `_RefreshLockEntry` with sorted `__all__ = ("OAuthAccountService",)`.
- `src/py/vertebra/framework/auth/oauth_accounts/__init__.py`:
  - Re-export all 19 public symbols from `models`, `tokens`, `stores`, `memory`, and `services`.
- Zero inline `#` comments across all four files.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Submodule structure | Verify `models.py`, `tokens.py`, `stores.py`, `memory.py`, `services.py`, `__init__.py` exist | Acyclic import graph with zero shadowing of `oauth.py` |
| OAuth accounts suite | Run `test_oauth_accounts.py` | All tests pass |
| Static checks | Run `ruff check`, `mypy`, and `pyright` on `framework/auth/oauth_accounts/` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/auth/oauth_accounts/
uv run --no-sync mypy src/py/vertebra/framework/auth/oauth_accounts/
uv run --no-sync pyright src/py/vertebra/framework/auth/oauth_accounts/
uv run --no-sync pytest src/py/tests/unit/framework/auth/test_oauth_accounts.py -q --tb=short
```

## Acceptance Criteria

- `framework/auth/oauth_accounts/` exposes `models.py`, `tokens.py`, `stores.py`, `memory.py`, `services.py`, and `__init__.py`.
- All 19 public exports resolve identically and all checks pass.
