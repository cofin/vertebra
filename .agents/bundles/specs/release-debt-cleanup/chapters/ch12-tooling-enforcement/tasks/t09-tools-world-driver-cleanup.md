---
type: Task
id: "ch12-tooling-enforcement:t09"
chapter_id: ch12-tooling-enforcement
title: "Rename world drivers and share the loop lock"
description: "Rename Native* and misnamed world drivers, share one per-loop lock helper across the four drivers, and type the row coercion."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch12-tooling-enforcement:t08"
read_set:
  - "tools/benchmarks/apps/_db_drivers.py"
  - "tools/benchmarks/apps/_db_orm_drivers.py"
  - "tools/benchmarks/apps/_data_backend.py"
files:
  - "tools/benchmarks/apps/_db_drivers.py"
  - "tools/benchmarks/apps/_db_orm_drivers.py"
  - "tools/benchmarks/apps/_data_backend.py"
  - "src/py/tests/unit/tools/test_e2e_benchmarks.py"
  - "src/py/tests/unit/tools/test_data_apps_native.py"
tests:
  - "src/py/tests/unit/tools/test_e2e_benchmarks.py"
  - "src/py/tests/unit/tools/test_data_apps_native.py"
estimated_loc: 250
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: 7afebcff
last_reviewed_commit: null
verification_evidence: "72 passed; 0 stale Native*/Stdlib* driver names; shared _LoopInitLocks; typed row helpers"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: 7afebcff
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: db-drivers
    resource: tools/benchmarks/apps/_db_drivers.py
    title: "Benchmark world drivers"
  - id: guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: "Naming, layout, and hot-path rules"
tags:
  - tools
  - benchmarks
  - naming
---

# Rename world drivers and share the loop lock

## Objective & Scope Boundary

The world-driver classes break the no-`Native*` rule, one name lies about its driver, and each class repeats `_loop_init_lock` setup [^scout] [^guidelines]. This task renames them, shares the lock helper, and replaces the `Any` row ladder. The file split is `t10`.

## Bounded Read Manifest

- `_db_drivers.py::WorldDriver`, `record_to_world_row`, `NativeSQLiteWorldDriver`, `StdlibSQLiteWorldDriver`, `NativePostgresWorldDriver`, `StdlibPostgresWorldDriver`, `build_world_driver` [^db-drivers]
- Importers: `_db_orm_drivers.py`, `_data_backend.py`, `test_e2e_benchmarks.py`, `test_data_apps_native.py`

## Contracts & Edge Cases

- Renames: `NativeSQLiteWorldDriver` to `SQLiteWorldDriver`, `StdlibSQLiteWorldDriver` to `Sqlite3WorldDriver`, `NativePostgresWorldDriver` to `PostgresWorldDriver`, `StdlibPostgresWorldDriver` to `PsycopgWorldDriver`. No aliases.
- One private helper owns the per-event-loop init lock; each driver calls it instead of its own `_loop_init_lock` block.
- `record_to_world_row` takes the concrete row type each driver returns (tuple or mapping). Each driver converts its own row; the `None`/`Mapping`/`Sequence`/`getattr` ladder goes away.
- `WorldDriver` protocol method names stay; renaming them is a non-goal for tools.
- Class `equivalent` for callers inside `tools/` and tests.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Driver factory | `build_world_driver` for each backend | Returns renamed class |
| Brokered and per-worker Postgres | `test_e2e_benchmarks.py` cases | Pass with new names |
| Native SQLite app | `test_data_apps_native.py` | Pass |

## Verification

```bash
uv run --no-sync ruff check tools/benchmarks && uv run --no-sync pytest src/py/tests/unit/tools/test_e2e_benchmarks.py src/py/tests/unit/tools/test_data_apps_native.py -q --tb=short
```

## Acceptance Criteria

- `git grep -n -E "Native(SQLite|Postgres)WorldDriver|StdlibPostgresWorldDriver" -- tools src` returns nothing.
- `_loop_init_lock` setup exists once.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^db-drivers]: `tools/benchmarks/apps/_db_drivers.py` — Benchmark world drivers.
[^guidelines]: `.agents/bundles/product/product-guidelines.md` — Naming, layout, and hot-path rules.
