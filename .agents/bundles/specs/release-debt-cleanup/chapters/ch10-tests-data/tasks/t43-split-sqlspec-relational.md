---
type: Task
id: "ch10-tests-data:t43"
chapter_id: ch10-tests-data
title: "Split the relational SQLSpec suite per engine"
description: "Split test_sqlspec_sqlite_mysql_mssql_duckdb.py into one file per engine under extensions/sqlspec/adapters/."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t42"
read_set:
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
tests:
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
estimated_loc: 5000
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R1-R9 and Owner Approval Register"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
    title: "Chapter rules, keep list, and target layout"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md
    title: "Scout audit of database and extension tests"
  - id: test-matrix
    resource: .agents/bundles/knowledge/testing/polyglot-test-matrix.md
    title: "Test matrix cited source paths"
tags:
  - tests
  - sqlspec
  - layout
---

# Split the relational SQLSpec suite per engine

## Objective & Scope Boundary

Give each relational SQLSpec adapter one test file in the order: config, driver, ADK, events, reconcile. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py`
- `src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py`
- `src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py`
- `src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py`
- `src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py`
- `src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Route by name prefix: `test_sqlite_*`, `test_mysql_*`, `test_mssql_*`, and `test_duckdb_*` to their engine files; `test_relational_*` and the remaining shared tests to `test_adapter_contract.py`.
- Within each engine file, order tests by subject so the reconcile tests no longer trail another engine's ADK block.
- Move test functions verbatim. Only imports, fixtures, and module docstrings change. Fixtures used by more than one new file move to the directory `conftest.py`.
- Update every reference to each moved file in this commit. Run `git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'` per moved file and rewrite each hit to the new path, including `polyglot-test-matrix.md` `sources:` and footnotes[^test-matrix].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Directory suite | `pytest src/py/tests/unit/extensions/sqlspec/adapters/` | Same test count as before. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/ -q --tb=short -n auto
```

## Acceptance Criteria

- `test_sqlspec_sqlite_mysql_mssql_duckdb.py` no longer exists.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix cited source paths.
