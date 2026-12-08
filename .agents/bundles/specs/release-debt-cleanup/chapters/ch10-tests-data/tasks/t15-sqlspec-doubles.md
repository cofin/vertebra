---
type: Task
id: "ch10-tests-data:t15"
chapter_id: ch10-tests-data
title: "Hoist shared SQLSpec doubles into one module"
description: "Create tests/unit/extensions/sqlspec/_doubles.py with cursor, stream, pool, and bind-connection doubles."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t02"
  - "ch10-tests-data:t03"
  - "ch10-tests-data:t08"
  - "ch10-tests-data:t10"
  - "ch10-tests-data:t14"
read_set:
  - src/py/tests/unit/extensions/sqlspec/_doubles.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/extensions/sqlspec/__init__.py
  - src/py/tests/unit/extensions/sqlspec/_doubles.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
tests:
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
estimated_loc: 350
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: f2164e4a
last_reviewed_commit: bc69d87d
verification_evidence: "Shared extensions/sqlspec/_doubles.py extracted; 1498 passed; 0 test-to-test imports"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: f2164e4a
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
tags:
  - tests
  - sqlspec
  - doubles
---

# Hoist shared SQLSpec doubles into one module

## Objective & Scope Boundary

Replace repeated SQLSpec test doubles with one definition each in `extensions/sqlspec/_doubles.py`. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/extensions/sqlspec/_doubles.py`
- `src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py`
- `src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py`
- `src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py`
- `src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py`
- `src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py`
- `src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Move one copy each of `_TrackingStream`, `_RecordingSyncCursor`, `_RecordingAsyncCursor`, `_CountingSyncCursor`, `_CountingAsyncCursor`, and `_FakeCursorWithRowId` into `_doubles.py` without the leading underscore.
- Collapse the in-file duplicate `_FakeSyncPool` and `_FakeAsyncPool` classes in `test_sqlspec_sqlite_mysql_mssql_duckdb.py` into `_doubles.py`.
- Move `_NativeBindConnection` from `test_sqlspec_vtb_stacks.py` to `_doubles.py`; `test_sqlalchemy_vtb_dialects_and_dbapi.py` imports it from there.
- Every new test directory gets an empty `__init__.py`; without it pytest inserts the directory on `sys.path` and a folder such as `django/` shadows the real package.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Single definition | `grep -rhoE '^class _?TrackingStream' src/py/tests/unit/extensions` | One hit. |
| No test-module imports | `git grep -n 'from tests.unit.extensions.test_' src/py/tests` | No hits. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py -q --tb=short -n auto
```

## Acceptance Criteria

- Each listed SQLSpec double has one definition.
- No extension test imports from another test module.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
