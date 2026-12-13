---
type: Task
id: "ch08:t18"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in sqlspec/adapters/mysql, oracle, and postgres"
description: "Remove from __future__ import annotations across src/py/vertebra/extensions/sqlspec/adapters/{mysql,oracle,postgres} (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/mysql/driver.py:1-50"
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py:1-50"
  - "src/py/vertebra/extensions/sqlspec/adapters/postgres/driver.py:1-50"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/mysql
  - src/py/vertebra/extensions/sqlspec/adapters/oracle
  - src/py/vertebra/extensions/sqlspec/adapters/postgres
tests:
  - src/py/tests/unit/extensions/sqlspec/test_driver.py
estimated_loc: 130
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: sqlspec-mysql
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mysql/driver.py"
    title: "SQLSpec MySQL adapter"
  - id: sqlspec-oracle
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py"
    title: "SQLSpec Oracle adapter"
  - id: sqlspec-postgres
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/postgres/driver.py"
    title: "SQLSpec PostgreSQL adapter"
tags:
  - annotations
  - sqlspec
  - mysql
  - oracle
  - postgres
---

# ch08:t18 — Remove Future Annotations in `sqlspec/adapters/mysql`, `oracle`, and `postgres`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` module under `src/py/vertebra/extensions/sqlspec/adapters/{mysql,oracle,postgres}/` (`#355`)[^sqlspec-mysql][^sqlspec-oracle][^sqlspec-postgres].

Out of scope: other SQLSpec adapters and core (`ch08:t17`, `ch08:t19`–`ch08:t20`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/mysql/driver.py:1-50` — future import and MySQL SQLSpec types.
- `src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py:1-50` — future import and Oracle SQLSpec types.
- `src/py/vertebra/extensions/sqlspec/adapters/postgres/driver.py:1-50` — future import and Postgres SQLSpec types.
- Discover all matching `.py` files via `rg -l`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across `mysql`, `oracle`, and `postgres` SQLSpec adapter packages.
- Keep optional `sqlspec`, `google.adk`, `pyarrow`, and native driver types inside `if TYPE_CHECKING:` blocks and quote annotations referencing them.
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `sqlspec/adapters/{mysql,oracle,postgres}` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `sqlspec/adapters/{mysql,oracle,postgres}` | All exit `0` |
| Unit suite | `src/py/tests/unit/extensions/sqlspec/test_driver.py` | Passes cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/extensions/sqlspec/adapters/mysql src/py/vertebra/extensions/sqlspec/adapters/oracle src/py/vertebra/extensions/sqlspec/adapters/postgres && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/mysql src/py/vertebra/extensions/sqlspec/adapters/oracle src/py/vertebra/extensions/sqlspec/adapters/postgres
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/mysql src/py/vertebra/extensions/sqlspec/adapters/oracle src/py/vertebra/extensions/sqlspec/adapters/postgres
uv run --no-sync pyright src/py/vertebra/extensions/sqlspec/adapters/mysql src/py/vertebra/extensions/sqlspec/adapters/oracle src/py/vertebra/extensions/sqlspec/adapters/postgres
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_driver.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `sqlspec/adapters/{mysql,oracle,postgres}`.
- [ ] `ruff check`, `mypy`, `pyright`, and `test_driver.py` exit `0`.
