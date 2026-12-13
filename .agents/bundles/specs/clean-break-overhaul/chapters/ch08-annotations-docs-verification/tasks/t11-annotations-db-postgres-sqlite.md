---
type: Task
id: "ch08:t11"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in db/adapters/postgres and sqlite"
description: "Remove from __future__ import annotations across src/py/vertebra/db/adapters/postgres and src/py/vertebra/db/adapters/sqlite (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/postgres/driver.py:1-11"
  - "src/py/vertebra/db/adapters/sqlite/driver.py:1-11"
files:
  - src/py/vertebra/db/adapters/postgres
  - src/py/vertebra/db/adapters/sqlite
tests:
  - src/py/tests/unit/db/adapters/postgres/test_types.py
  - src/py/tests/unit/db/adapters/sqlite/test_driver.py
estimated_loc: 225
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: db-pg
    resource: "repo:src/py/vertebra/db/adapters/postgres/driver.py"
    title: "PostgreSQL adapter package"
  - id: db-sqlite
    resource: "repo:src/py/vertebra/db/adapters/sqlite/driver.py"
    title: "SQLite adapter package"
tags:
  - annotations
  - database
  - postgres
  - sqlite
---

# ch08:t11 — Remove Future Annotations in `db/adapters/postgres` and `sqlite`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` module under `src/py/vertebra/db/adapters/postgres/` and `src/py/vertebra/db/adapters/sqlite/` (`#355`)[^db-pg][^db-sqlite].

Out of scope: other `db/adapters/` engines (`ch08:t12`–`ch08:t15`) and `db` core (`ch08:t16`).

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/postgres/driver.py:1-11` — future import and Postgres driver types.
- `src/py/vertebra/db/adapters/sqlite/driver.py:1-11` — future import and SQLite driver types.
- Discover all matching `.py` files via `rg -l "from __future__ import annotations" src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/sqlite`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across `db/adapters/postgres` and `db/adapters/sqlite`.
- Keep optional native extension stub types (`vertebra._postgres`, `vertebra._sqlite`, `pyarrow`, `polars`) inside `if TYPE_CHECKING:` blocks and quote annotations referencing them; keep database adapter isolation from `vertebra.agent` intact.
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `db/adapters/{postgres,sqlite}` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `db/adapters/{postgres,sqlite}` | All exit `0` |
| Unit suites | `postgres/test_types.py`, `sqlite/test_driver.py` | Pass cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/sqlite && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/sqlite
uv run --no-sync mypy src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/sqlite
uv run --no-sync pyright src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/sqlite
uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_types.py src/py/tests/unit/db/adapters/sqlite/test_driver.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `db/adapters/postgres` and `db/adapters/sqlite`.
- [ ] `ruff check`, `mypy`, `pyright`, and canonical Postgres/SQLite adapter tests exit `0`.
