---
type: Task
id: "ch04-db-adapters:t33"
chapter_id: ch04-db-adapters
title: "Layout pass for BigQuery, Spanner, DuckDB, SQLite, and DataFusion"
description: "Reorder classes and modules public-then-private and drop private mixed suffixes in bigquery/, spanner/, duckdb/, sqlite/, datafusion/, and _gcp.py."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch04-db-adapters:t30"
read_set:
  - src/py/vertebra/db/adapters/bigquery
  - src/py/vertebra/db/adapters/spanner
  - src/py/vertebra/db/adapters/duckdb
  - src/py/vertebra/db/adapters/sqlite
  - src/py/vertebra/db/adapters/datafusion
  - src/py/vertebra/db/driver/_gcp.py
files:
  - src/py/vertebra/db/adapters/bigquery
  - src/py/vertebra/db/adapters/spanner
  - src/py/vertebra/db/adapters/duckdb
  - src/py/vertebra/db/adapters/sqlite
  - src/py/vertebra/db/adapters/datafusion
  - src/py/vertebra/db/driver/_gcp.py
tests:
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_sqlite_driver.py
estimated_loc: 150
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: 78e7e1b1
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: 78e7e1b1
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
tags:
  - adapters
  - layout
  - readability
---

# Layout pass: cloud and embedded engines

## Objective & Scope Boundary

Apply the layout rules to the remaining packages. Class `equivalent`. [^scout-db-adapters] [^chapter-spec] [^layout-pattern]

## Bounded Read Manifest

- Each file in the listed packages, top to bottom.

## Contracts & Edge Cases

- Module order: docstring, imports, `TYPE_CHECKING` block, `__all__`, public definitions, private definitions.
- Class order: `__slots__`, class variables, `__init__`, properties, public methods, private methods.
- Module-level private helpers used by one class become private static methods of that class.
- Apply the naming rule for private methods: on a sync-only or async-only class, drop the `_sync`/`_async` suffix to the regular name; on a mixed class, suffix both `_sync` and `_async` and remove the unsuffixed name.
- Sync-only/async-only suffix drops: rename `SyncBigQueryDriver._run_query_sync` -> `_run_query`, `AsyncBigQueryDriver._run_query_async` -> `_run_query`, and `AsyncDuckDBDriver._refresh_dynamic_secrets_async` -> `_refresh_dynamic_secrets`.
- No body changes beyond the moves and private renames.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Behavior | listed tests | Pass unchanged |
| Lint | ruff and mypy on the packages | Clean |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_bigquery.py src/py/tests/unit/db/test_spanner.py src/py/tests/unit/db/test_spanner_queue_and_cdc.py src/py/tests/unit/db/test_duckdb_driver.py src/py/tests/unit/db/test_sqlite_driver.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/bigquery src/py/vertebra/db/adapters/spanner src/py/vertebra/db/adapters/duckdb src/py/vertebra/db/adapters/sqlite src/py/vertebra/db/adapters/datafusion src/py/vertebra/db/driver/_gcp.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/bigquery src/py/vertebra/db/adapters/spanner src/py/vertebra/db/adapters/duckdb src/py/vertebra/db/adapters/sqlite src/py/vertebra/db/adapters/datafusion src/py/vertebra/db/driver/_gcp.py && uv run --no-sync mypy src/py/vertebra/db/adapters/bigquery src/py/vertebra/db/adapters/spanner src/py/vertebra/db/adapters/duckdb src/py/vertebra/db/adapters/sqlite src/py/vertebra/db/adapters/datafusion src/py/vertebra/db/driver/_gcp.py
```

## Acceptance Criteria

- No public method follows a private method in any class in the listed files.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
