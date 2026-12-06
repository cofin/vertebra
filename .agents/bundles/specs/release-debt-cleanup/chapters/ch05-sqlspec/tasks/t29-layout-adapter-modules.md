---
type: Task
id: "ch05-sqlspec:t29"
chapter_id: ch05-sqlspec
title: "Reorder SQLSpec adapter modules"
description: "Layout pass across adapters/<engine>/ modules other than __init__.py."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch05-sqlspec:t15"
  - "ch05-sqlspec:t18"
  - "ch05-sqlspec:t21"
  - "ch05-sqlspec:t22"
  - "ch05-sqlspec:t24"
  - "ch05-sqlspec:t25"
read_set:
  - .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
files:
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/
tests:
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
estimated_loc: 500
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T23:05:00Z"
last_verified_commit: 234bd468
last_reviewed_commit: 234bd468
verification_evidence: "Dual review remediated at 234bd468: ruff/mypy/pyright 0 errors across 136 files; 1,965 passed in 43.95s; provider/_sync.py and provider/_async.py aligned; review_setup validate exit 0"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T23:05:00Z"
commit: 47234316
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
tags:
  - sqlspec
  - cleanup
  - layout
  - readability
---

# Reorder SQLSpec adapter modules

## Objective & Scope Boundary

Apply scout finding 16 to adapter modules [^scout]. Engine `__init__.py` files are owned by t18 and stay out. Class: `equivalent`. Requirement: R5.

## Bounded Read Manifest

- Every `.py` file under `adapters/<engine>/` except `__init__.py`.
- The layout pattern chapter [^layout-pattern].

## Contracts & Edge Cases

- Order each module as docstring, imports, `TYPE_CHECKING`, `__all__`, public, private [^layout-pattern].
- Order each class as slots, class attributes, `__init__`, properties, public, private. Move class attributes declared after methods (scout finding 16) to the top.
- Move module-level private functions used by one class onto that class as static or private methods.
- Delete `_ = x` unused-argument lines. Ruff selects `E, F, I, UP, B, SIM`, so no rule needs them.
- Hot-path functions keep their bodies; only position changes.
- Example from the scout: `adapters/sqlite/adk.py` helpers above `SQLiteADKConfig` move below the public classes.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Behavior | Listed tests | Same pass count as before |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py \
  src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py \
  src/py/tests/unit/extensions/test_sqlspec_spanner.py \
  src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py \
  src/py/tests/unit/extensions/test_sqlspec_bigquery.py \
  src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py \
  src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py \
  src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py \
  -q --tb=short
```

Run `make bench-micro` before the first edit and after the last; compare with `make bench-check`. This is outside the 60-second check.

## Acceptance Criteria

- Every adapter module follows the layout order.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
