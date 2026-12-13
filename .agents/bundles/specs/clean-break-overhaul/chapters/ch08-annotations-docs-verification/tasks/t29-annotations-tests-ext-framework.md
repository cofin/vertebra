---
type: Task
id: "ch08:t29"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in src/py/tests/unit/extensions and framework"
description: "Remove from __future__ import annotations across src/py/tests/unit/extensions (58 files) and src/py/tests/unit/framework (52 files) (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch08:t01"
  - "ch08:t02"
  - "ch08:t03"
  - "ch08:t04"
  - "ch08:t07"
  - "ch08:t09"
  - "ch08:t10"
  - "ch08:t16"
  - "ch08:t20"
  - "ch08:t21"
  - "ch08:t22"
  - "ch08:t23"
  - "ch08:t24"
  - "ch08:t25"
  - "ch08:t27"
read_set:
  - "src/py/tests/unit/extensions/sqlspec/test_driver.py:1-45"
  - "src/py/tests/unit/framework/auth/test_oauth_accounts.py:1-45"
files:
  - src/py/tests/unit/extensions
  - src/py/tests/unit/framework
tests:
  - src/py/tests/unit/extensions
  - src/py/tests/unit/framework
estimated_loc: 220
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: ext-tests
    resource: "repo:src/py/tests/unit/extensions/sqlspec/test_driver.py"
    title: "Extensions unit tests"
  - id: fw-tests
    resource: "repo:src/py/tests/unit/framework/auth/test_oauth_accounts.py"
    title: "Framework unit tests"
tags:
  - annotations
  - tests
  - extensions
  - framework
---

# ch08:t29 — Remove Future Annotations in `src/py/tests/unit/extensions` and `framework`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` file under `src/py/tests/unit/extensions/` and `src/py/tests/unit/framework/` (`#355`)[^ext-tests][^fw-tests].

Out of scope: `src/py/tests/unit/db/adapters` (`ch08:t28`) and remaining unit/integration tests (`ch08:t30`).

## Bounded Read Manifest

- `src/py/tests/unit/extensions/sqlspec/test_driver.py:1-45` — future import and SQLSpec test annotations.
- `src/py/tests/unit/framework/auth/test_oauth_accounts.py:1-45` — future import and framework auth test annotations.
- Discover all matching `.py` files via `rg -l "from __future__ import annotations" src/py/tests/unit/extensions src/py/tests/unit/framework`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across `src/py/tests/unit/extensions/` and `src/py/tests/unit/framework/`.
- Pay close attention to route handler and `msgspec.Struct` / Pydantic / Litestar / FastAPI test fixtures defined inside test functions: verify parameter and return annotations resolve cleanly at runtime when handlers register.
- Quote only `TYPE_CHECKING`-only names and genuine forward/self references; satisfy Ruff `UP037` and Mypy `strict = true`.
- Keep zero inline `#` comments (`PY-02`).

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `src/py/tests/unit/{extensions,framework}` | `rg` returns zero matches |
| Ruff & Mypy | `src/py/tests/unit/{extensions,framework}` | Both exit `0` |
| Unit suites | `pytest src/py/tests/unit/extensions src/py/tests/unit/framework` | Pass cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/tests/unit/extensions src/py/tests/unit/framework && exit 1 || true
uv run --no-sync ruff check src/py/tests/unit/extensions src/py/tests/unit/framework
uv run --no-sync mypy src/py/tests/unit/extensions src/py/tests/unit/framework
uv run --no-sync pytest src/py/tests/unit/extensions src/py/tests/unit/framework -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `src/py/tests/unit/extensions/` and `src/py/tests/unit/framework/`.
- [ ] `ruff check`, `mypy`, and unit test suites exit `0`.
