---
type: Task
id: "ch08:t28"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in src/py/tests/unit/db/adapters"
description: "Remove from __future__ import annotations across src/py/tests/unit/db/adapters (88 files) (#355), quoting only genuine forward and TYPE_CHECKING-only names."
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
  - "src/py/tests/unit/db/adapters/postgres/test_types.py:1-45"
  - "src/py/tests/unit/db/adapters/sqlite/test_driver.py:1-45"
files:
  - src/py/tests/unit/db/adapters
tests:
  - src/py/tests/unit/db/adapters
estimated_loc: 215
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: db-adapter-tests
    resource: "repo:src/py/tests/unit/db/adapters/postgres/test_types.py"
    title: "Database adapter unit tests"
tags:
  - annotations
  - tests
  - database
---

# ch08:t28 — Remove Future Annotations in `src/py/tests/unit/db/adapters`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` file under `src/py/tests/unit/db/adapters/` (`#355`)[^db-adapter-tests]. Runs after all `src/py/vertebra/` and `tools/` annotation tasks finish so no test-target write conflict occurs.

Out of scope: other `src/py/tests/` directories (`ch08:t29`, `ch08:t30`).

## Bounded Read Manifest

- `src/py/tests/unit/db/adapters/postgres/test_types.py:1-45` — future import and adapter test annotations.
- `src/py/tests/unit/db/adapters/sqlite/test_driver.py:1-45` — future import and driver test annotations.
- Discover all matching `.py` files via `rg -l "from __future__ import annotations" src/py/tests/unit/db/adapters`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across `src/py/tests/unit/db/adapters/`.
- Quote only `TYPE_CHECKING`-only names and genuine forward/self references (including local test helper classes defined inside test functions).
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037` and Mypy `strict = true`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `src/py/tests/unit/db/adapters` | `rg` returns zero matches |
| Ruff & Mypy | `src/py/tests/unit/db/adapters` | Both exit `0` |
| Unit suite | `pytest src/py/tests/unit/db/adapters` | Passes cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/tests/unit/db/adapters && exit 1 || true
uv run --no-sync ruff check src/py/tests/unit/db/adapters
uv run --no-sync mypy src/py/tests/unit/db/adapters
uv run --no-sync pytest src/py/tests/unit/db/adapters -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `src/py/tests/unit/db/adapters/`.
- [ ] `ruff check`, `mypy`, and `pytest src/py/tests/unit/db/adapters` exit `0`.
