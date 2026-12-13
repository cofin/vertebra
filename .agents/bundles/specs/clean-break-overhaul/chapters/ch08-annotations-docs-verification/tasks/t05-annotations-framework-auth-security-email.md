---
type: Task
id: "ch08:t05"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in framework/auth, security, and email"
description: "Remove from __future__ import annotations across src/py/vertebra/framework/auth, src/py/vertebra/framework/security, and src/py/vertebra/framework/email (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/framework/auth/api_keys.py:1-55"
  - "src/py/vertebra/framework/security/jwt.py:1-55"
  - "src/py/vertebra/framework/email/base.py:1-50"
files:
  - src/py/vertebra/framework/auth
  - src/py/vertebra/framework/security
  - src/py/vertebra/framework/email
tests:
  - src/py/tests/unit/framework/security/test_principal.py
  - src/py/tests/unit/framework/test_email_providers.py
estimated_loc: 240
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: fw-auth
    resource: "repo:src/py/vertebra/framework/auth/api_keys.py"
    title: "Framework API keys and auth package"
  - id: fw-security
    resource: "repo:src/py/vertebra/framework/security/jwt.py"
    title: "Framework JWT security module"
  - id: fw-email
    resource: "repo:src/py/vertebra/framework/email/base.py"
    title: "Framework email transports package"
tags:
  - annotations
  - framework
  - auth
  - security
  - email
---

# ch08:t05 — Remove Future Annotations in `framework/auth`, `security`, and `email`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` module under `src/py/vertebra/framework/auth/` (including split `accounts/` and `oauth_accounts/` packages from `ch06` plus `_common.py` from `ch05`), `src/py/vertebra/framework/security/` (including `_plugin/` from `ch06`), and `src/py/vertebra/framework/email/` (`#355`)[^fw-auth][^fw-security][^fw-email].

Out of scope: other `framework/` subpackages (owned by `ch08:t06` and `ch08:t07`).

## Bounded Read Manifest

- `src/py/vertebra/framework/auth/api_keys.py:1-55` — future import, `TYPE_CHECKING` imports, and protocol annotations.
- `src/py/vertebra/framework/security/jwt.py:1-55` — future import and JWT security `TYPE_CHECKING` imports.
- `src/py/vertebra/framework/email/base.py:1-50` — future import and `EmailReceipt` annotations.
- Discover all `.py` files carrying `from __future__ import annotations` inside the three owned directories at execution time via `rg -l`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across all modules in `framework/auth/`, `framework/security/`, and `framework/email/`.
- Quote `TYPE_CHECKING`-only imports (such as `Vertebra`, `Request`, `Response`, `Route`, `webauthn`, `cryptography`, and storage/cache protocols) and genuine forward/self references.
- Never hoist optional dependencies or circular `Vertebra` imports out of `if TYPE_CHECKING:` blocks.
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `src/py/vertebra/framework/{auth,security,email}` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `src/py/vertebra/framework/{auth,security,email}` | All exit `0` |
| Unit suites | `test_principal.py`, `test_email_providers.py` | Pass cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/framework/auth src/py/vertebra/framework/security src/py/vertebra/framework/email && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/framework/auth src/py/vertebra/framework/security src/py/vertebra/framework/email
uv run --no-sync mypy src/py/vertebra/framework/auth src/py/vertebra/framework/security src/py/vertebra/framework/email
uv run --no-sync pyright src/py/vertebra/framework/auth src/py/vertebra/framework/security src/py/vertebra/framework/email
uv run --no-sync pytest src/py/tests/unit/framework/security/test_principal.py src/py/tests/unit/framework/test_email_providers.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `framework/auth`, `framework/security`, and `framework/email`.
- [ ] `ruff check`, `mypy`, `pyright`, and canonical security/email tests exit `0`.
