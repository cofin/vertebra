---
type: Task
id: "ch08:t19"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in sqlspec/adapters/spanner, sqlite, and _adk"
description: "Remove from __future__ import annotations across src/py/vertebra/extensions/sqlspec/adapters/{spanner,sqlite} and src/py/vertebra/extensions/sqlspec/_adk (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py:1-50"
  - "src/py/vertebra/extensions/sqlspec/adapters/sqlite/driver.py:1-50"
  - "src/py/vertebra/extensions/sqlspec/_adk/_exec.py:1-50"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/spanner
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite
  - src/py/vertebra/extensions/sqlspec/_adk
tests:
  - src/py/tests/unit/extensions/sqlspec/test_cache_hit.py
estimated_loc: 145
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: sqlspec-spanner
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py"
    title: "SQLSpec Spanner adapter"
  - id: sqlspec-sqlite
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/sqlite/driver.py"
    title: "SQLSpec SQLite adapter"
  - id: sqlspec-adk
    resource: "repo:src/py/vertebra/extensions/sqlspec/_adk/_exec.py"
    title: "SQLSpec shared ADK base package"
tags:
  - annotations
  - sqlspec
  - spanner
  - sqlite
  - adk
---

# ch08:t19 — Remove Future Annotations in `sqlspec/adapters/spanner`, `sqlite`, and `_adk`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` module under `src/py/vertebra/extensions/sqlspec/adapters/spanner/`, `src/py/vertebra/extensions/sqlspec/adapters/sqlite/`, and `src/py/vertebra/extensions/sqlspec/_adk/` (`#355`)[^sqlspec-spanner][^sqlspec-sqlite][^sqlspec-adk].

Out of scope: other SQLSpec adapters (`ch08:t17`–`ch08:t18`) and SQLSpec core (`ch08:t20`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py:1-50` — future import and Spanner SQLSpec types.
- `src/py/vertebra/extensions/sqlspec/adapters/sqlite/driver.py:1-50` — future import and SQLite SQLSpec types.
- `src/py/vertebra/extensions/sqlspec/_adk/_exec.py:1-50` — future import and shared ADK types.
- Discover all matching `.py` files via `rg -l`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across `spanner`, `sqlite`, and `_adk`.
- Keep optional `sqlspec`, `google.adk`, and native driver types inside `if TYPE_CHECKING:` blocks and quote annotations referencing them.
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `sqlspec/adapters/{spanner,sqlite}`, `sqlspec/_adk` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `sqlspec/adapters/{spanner,sqlite}`, `sqlspec/_adk` | All exit `0` |
| Unit suite | `src/py/tests/unit/extensions/sqlspec/test_cache_hit.py` | Passes cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/extensions/sqlspec/adapters/spanner src/py/vertebra/extensions/sqlspec/adapters/sqlite src/py/vertebra/extensions/sqlspec/_adk && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/spanner src/py/vertebra/extensions/sqlspec/adapters/sqlite src/py/vertebra/extensions/sqlspec/_adk
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/spanner src/py/vertebra/extensions/sqlspec/adapters/sqlite src/py/vertebra/extensions/sqlspec/_adk
uv run --no-sync pyright src/py/vertebra/extensions/sqlspec/adapters/spanner src/py/vertebra/extensions/sqlspec/adapters/sqlite src/py/vertebra/extensions/sqlspec/_adk
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_cache_hit.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `sqlspec/adapters/{spanner,sqlite}` and `sqlspec/_adk`.
- [ ] `ruff check`, `mypy`, `pyright`, and `test_cache_hit.py` exit `0`.
