---
type: Task
id: "ch08:t15"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in db/adapters/databricks, duckdb, and sybase"
description: "Remove from __future__ import annotations across src/py/vertebra/db/adapters/databricks, duckdb, and sybase (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/databricks/driver.py:1-11"
  - "src/py/vertebra/db/adapters/duckdb/driver.py:1-11"
  - "src/py/vertebra/db/adapters/sybase/driver.py:1-11"
files:
  - src/py/vertebra/db/adapters/databricks
  - src/py/vertebra/db/adapters/duckdb
  - src/py/vertebra/db/adapters/sybase
tests:
  - src/py/tests/unit/db/adapters/databricks/test_driver.py
  - src/py/tests/unit/db/adapters/duckdb/test_driver.py
  - src/py/tests/unit/db/adapters/sybase/test_driver.py
estimated_loc: 80
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: db-databricks
    resource: "repo:src/py/vertebra/db/adapters/databricks/driver.py"
    title: "Databricks adapter package"
  - id: db-duckdb
    resource: "repo:src/py/vertebra/db/adapters/duckdb/driver.py"
    title: "DuckDB adapter package"
  - id: db-sybase
    resource: "repo:src/py/vertebra/db/adapters/sybase/driver.py"
    title: "Sybase adapter package"
tags:
  - annotations
  - database
  - databricks
  - duckdb
  - sybase
---

# ch08:t15 — Remove Future Annotations in `db/adapters/databricks`, `duckdb`, and `sybase`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` module under `src/py/vertebra/db/adapters/databricks/`, `src/py/vertebra/db/adapters/duckdb/`, and `src/py/vertebra/db/adapters/sybase/` (`#355`)[^db-databricks][^db-duckdb][^db-sybase].

Out of scope: other `db/adapters/` engines and `db` core (`ch08:t11`–`ch08:t14`, `ch08:t16`).

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/databricks/driver.py:1-11` — future import and Databricks types.
- `src/py/vertebra/db/adapters/duckdb/driver.py:1-11` — future import and DuckDB types.
- `src/py/vertebra/db/adapters/sybase/driver.py:1-11` — future import and Sybase types.
- Discover all matching `.py` files via `rg -l "from __future__ import annotations" src/py/vertebra/db/adapters/databricks src/py/vertebra/db/adapters/duckdb src/py/vertebra/db/adapters/sybase`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across `databricks`, `duckdb`, and `sybase` adapters.
- Keep optional companion extension imports (`vertebra._databricks`, `vertebra._duckdb`, `vertebra._sybase`, `pyarrow`) inside `if TYPE_CHECKING:` blocks and quote references to them.
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `db/adapters/{databricks,duckdb,sybase}` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `db/adapters/{databricks,duckdb,sybase}` | All exit `0` |
| Unit suites | `databricks/test_driver.py`, `duckdb/test_driver.py`, `sybase/test_driver.py` | Pass cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/db/adapters/databricks src/py/vertebra/db/adapters/duckdb src/py/vertebra/db/adapters/sybase && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/db/adapters/databricks src/py/vertebra/db/adapters/duckdb src/py/vertebra/db/adapters/sybase
uv run --no-sync mypy src/py/vertebra/db/adapters/databricks src/py/vertebra/db/adapters/duckdb src/py/vertebra/db/adapters/sybase
uv run --no-sync pyright src/py/vertebra/db/adapters/databricks src/py/vertebra/db/adapters/duckdb src/py/vertebra/db/adapters/sybase
uv run --no-sync pytest src/py/tests/unit/db/adapters/databricks/test_driver.py src/py/tests/unit/db/adapters/duckdb/test_driver.py src/py/tests/unit/db/adapters/sybase/test_driver.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `db/adapters/databricks`, `duckdb`, and `sybase`.
- [ ] `ruff check`, `mypy`, `pyright`, and canonical adapter tests exit `0`.
