---
type: Task
id: "ch08:t16"
chapter_id: ch08-annotations-docs-verification
title: "Remove remaining future annotations across vertebra/db core and datafusion"
description: "Remove from __future__ import annotations from db root modules, dbapi, dialer, driver (including _sql_queue.py), and adapters/datafusion across src/py/vertebra/db (#355), confirming zero matches in db/."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch08:t11"
  - "ch08:t12"
  - "ch08:t13"
  - "ch08:t14"
  - "ch08:t15"
read_set:
  - "src/py/vertebra/db/driver/_common.py:1-55"
  - "src/py/vertebra/db/dialer/_base.py:1-45"
  - "src/py/vertebra/db/dbapi/_sync.py:1-45"
files:
  - src/py/vertebra/db
tests:
  - src/py/tests/unit/db/driver/test_capabilities.py
  - src/py/tests/unit/db/test_arrow.py
estimated_loc: 130
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: db-common
    resource: "repo:src/py/vertebra/db/driver/_common.py"
    title: "Database driver shared base module"
  - id: db-dialer
    resource: "repo:src/py/vertebra/db/dialer/_base.py"
    title: "Cloud database dialer base module"
  - id: db-dbapi
    resource: "repo:src/py/vertebra/db/dbapi/_sync.py"
    title: "PEP 249 sync DB-API wrapper"
tags:
  - annotations
  - database
  - driver
  - dialer
---

# ch08:t16 — Remove Remaining Future Annotations Across `vertebra/db` Core and `datafusion`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from all remaining `.py` modules under `src/py/vertebra/db/` (`db/*.py`, `dbapi/`, `dialer/`, `driver/` including `db/driver/_sql_queue.py` from `ch05`, `adapters/__init__.py`, and `adapters/datafusion/`) (`#355`)[^db-common][^db-dialer][^db-dbapi].

Runs after `ch08:t11`–`ch08:t15` so the entire `src/py/vertebra/db/` tree reaches zero occurrences.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_common.py:1-55` — future import and base config/driver types.
- `src/py/vertebra/db/dialer/_base.py:1-45` — future import and dialer types.
- `src/py/vertebra/db/dbapi/_sync.py:1-45` — future import and cursor annotations.
- Discover every remaining file via `rg -l "from __future__ import annotations" src/py/vertebra/db`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` from every remaining `.py` file under `src/py/vertebra/db/`.
- Quote only `TYPE_CHECKING`-only names (`pyarrow`, `polars`, optional adapters) and genuine forward/self references; preserve upward import ban against `vertebra.agent`.
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `src/py/vertebra/db` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `src/py/vertebra/db` | All exit `0` |
| Unit suites | `test_capabilities.py`, `test_arrow.py` | Pass cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/db && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/db
uv run --no-sync mypy src/py/vertebra/db
uv run --no-sync pyright src/py/vertebra/db
uv run --no-sync pytest src/py/tests/unit/db/driver/test_capabilities.py src/py/tests/unit/db/test_arrow.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain anywhere under `src/py/vertebra/db/`.
- [ ] `ruff check`, `mypy`, `pyright`, and canonical DB driver/Arrow unit tests exit `0`.
