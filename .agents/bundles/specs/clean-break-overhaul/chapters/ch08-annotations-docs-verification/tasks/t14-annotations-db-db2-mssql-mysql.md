---
type: Task
id: "ch08:t14"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in db/adapters/db2, mssql, and mysql"
description: "Remove from __future__ import annotations across src/py/vertebra/db/adapters/db2, mssql, and mysql (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/db2/driver.py:1-13"
  - "src/py/vertebra/db/adapters/mssql/driver.py:1-11"
  - "src/py/vertebra/db/adapters/mysql/driver.py:1-14"
files:
  - src/py/vertebra/db/adapters/db2
  - src/py/vertebra/db/adapters/mssql
  - src/py/vertebra/db/adapters/mysql
tests:
  - src/py/tests/unit/db/adapters/db2/test_driver.py
  - src/py/tests/unit/db/adapters/mssql/test_driver.py
  - src/py/tests/unit/db/adapters/mysql/test_driver.py
estimated_loc: 120
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: db-db2
    resource: "repo:src/py/vertebra/db/adapters/db2/driver.py"
    title: "DB2 adapter package"
  - id: db-mssql
    resource: "repo:src/py/vertebra/db/adapters/mssql/driver.py"
    title: "MSSQL adapter package"
  - id: db-mysql
    resource: "repo:src/py/vertebra/db/adapters/mysql/driver.py"
    title: "MySQL adapter package"
tags:
  - annotations
  - database
  - db2
  - mssql
  - mysql
---

# ch08:t14 — Remove Future Annotations in `db/adapters/db2`, `mssql`, and `mysql`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` module under `src/py/vertebra/db/adapters/db2/`, `src/py/vertebra/db/adapters/mssql/`, and `src/py/vertebra/db/adapters/mysql/` (`#355`)[^db-db2][^db-mssql][^db-mysql].

Out of scope: other `db/adapters/` engines and `db` core (`ch08:t11`–`ch08:t13`, `ch08:t15`–`ch08:t16`).

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/db2/driver.py:1-13` — future import and DB2 types.
- `src/py/vertebra/db/adapters/mssql/driver.py:1-11` — future import and MSSQL types.
- `src/py/vertebra/db/adapters/mysql/driver.py:1-14` — future import and MySQL types.
- Discover all matching `.py` files via `rg -l "from __future__ import annotations" src/py/vertebra/db/adapters/db2 src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/mysql`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across `db2`, `mssql`, and `mysql` adapters.
- Keep optional companion extension imports (`vertebra._db2`, `vertebra._mssql`, `vertebra._mysql`) inside `if TYPE_CHECKING:` blocks and quote references to them.
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `db/adapters/{db2,mssql,mysql}` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `db/adapters/{db2,mssql,mysql}` | All exit `0` |
| Unit suites | `db2/test_driver.py`, `mssql/test_driver.py`, `mysql/test_driver.py` | Pass cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/db/adapters/db2 src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/mysql && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/db/adapters/db2 src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/mysql
uv run --no-sync mypy src/py/vertebra/db/adapters/db2 src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/mysql
uv run --no-sync pyright src/py/vertebra/db/adapters/db2 src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/mysql
uv run --no-sync pytest src/py/tests/unit/db/adapters/db2/test_driver.py src/py/tests/unit/db/adapters/mssql/test_driver.py src/py/tests/unit/db/adapters/mysql/test_driver.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `db/adapters/db2`, `mssql`, and `mysql`.
- [ ] `ruff check`, `mypy`, `pyright`, and canonical adapter tests exit `0`.
