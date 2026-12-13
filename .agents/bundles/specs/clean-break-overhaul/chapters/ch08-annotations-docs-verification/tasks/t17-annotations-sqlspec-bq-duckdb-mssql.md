---
type: Task
id: "ch08:t17"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in sqlspec/adapters/bigquery, duckdb, and mssql"
description: "Remove from __future__ import annotations across src/py/vertebra/extensions/sqlspec/adapters/{bigquery,duckdb,mssql} (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py:1-50"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/driver.py:1-50"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py:1-50"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb
  - src/py/vertebra/extensions/sqlspec/adapters/mssql
tests:
  - src/py/tests/unit/extensions/sqlspec/test_adk.py
estimated_loc: 120
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: sqlspec-bq
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py"
    title: "SQLSpec BigQuery adapter"
  - id: sqlspec-duckdb
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/duckdb/driver.py"
    title: "SQLSpec DuckDB adapter"
  - id: sqlspec-mssql
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py"
    title: "SQLSpec MSSQL adapter"
tags:
  - annotations
  - sqlspec
  - bigquery
  - duckdb
  - mssql
---

# ch08:t17 — Remove Future Annotations in `sqlspec/adapters/bigquery`, `duckdb`, and `mssql`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` module under `src/py/vertebra/extensions/sqlspec/adapters/{bigquery,duckdb,mssql}/` (`#355`)[^sqlspec-bq][^sqlspec-duckdb][^sqlspec-mssql].

Out of scope: other SQLSpec adapters and core (`ch08:t18`–`ch08:t20`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py:1-50` — future import and SQLSpec adapter types.
- `src/py/vertebra/extensions/sqlspec/adapters/duckdb/driver.py:1-50` — future import and DuckDB SQLSpec types.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py:1-50` — future import and MSSQL SQLSpec types.
- Discover all matching `.py` files via `rg -l`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across `bigquery`, `duckdb`, and `mssql` SQLSpec adapter packages.
- Keep optional `sqlspec`, `google.adk`, `pyarrow`, and native driver types inside `if TYPE_CHECKING:` blocks and quote annotations referencing them; preserve zero-Litestar import isolation.
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `sqlspec/adapters/{bigquery,duckdb,mssql}` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `sqlspec/adapters/{bigquery,duckdb,mssql}` | All exit `0` |
| Unit suite | `src/py/tests/unit/extensions/sqlspec/test_adk.py` | Passes cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/extensions/sqlspec/adapters/bigquery src/py/vertebra/extensions/sqlspec/adapters/duckdb src/py/vertebra/extensions/sqlspec/adapters/mssql && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/bigquery src/py/vertebra/extensions/sqlspec/adapters/duckdb src/py/vertebra/extensions/sqlspec/adapters/mssql
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/bigquery src/py/vertebra/extensions/sqlspec/adapters/duckdb src/py/vertebra/extensions/sqlspec/adapters/mssql
uv run --no-sync pyright src/py/vertebra/extensions/sqlspec/adapters/bigquery src/py/vertebra/extensions/sqlspec/adapters/duckdb src/py/vertebra/extensions/sqlspec/adapters/mssql
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_adk.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `sqlspec/adapters/{bigquery,duckdb,mssql}`.
- [ ] `ruff check`, `mypy`, `pyright`, and `test_adk.py` exit `0`.
