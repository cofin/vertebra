---
type: Task
id: "ch12-tooling-enforcement:t10"
chapter_id: ch12-tooling-enforcement
title: "Split world drivers into a db package"
description: "Pure move of _db_drivers.py into tools/benchmarks/apps/db/ with core, seed, sqlite, and postgres modules."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch12-tooling-enforcement:t09"
read_set:
  - "tools/benchmarks/apps/_db_drivers.py"
files:
  - "tools/benchmarks/apps/_db_drivers.py"
  - "tools/benchmarks/apps/db/__init__.py"
  - "tools/benchmarks/apps/db/core.py"
  - "tools/benchmarks/apps/db/seed.py"
  - "tools/benchmarks/apps/db/sqlite.py"
  - "tools/benchmarks/apps/db/postgres.py"
  - "tools/benchmarks/apps/_db_orm_drivers.py"
  - "tools/benchmarks/apps/_data_backend.py"
  - "tools/benchmarks/adapters/sql.py"
  - "src/py/tests/unit/tools/test_e2e_benchmarks.py"
  - "src/py/tests/unit/tools/test_data_apps_native.py"
tests:
  - "src/py/tests/unit/tools/test_e2e_benchmarks.py"
  - "src/py/tests/unit/tools/test_data_apps_native.py"
estimated_loc: 1000
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: ca6213f9
last_reviewed_commit: null
verification_evidence: "tools/benchmarks/apps/db/*.py all <= 367 lines; 92 passed; review_setup validate exit 0"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: ca6213f9
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: db-drivers
    resource: tools/benchmarks/apps/_db_drivers.py
    title: "Benchmark world drivers"
tags:
  - tools
  - layout
  - move
---

# Split world drivers into a db package

## Objective & Scope Boundary

`_db_drivers.py` mixes seeding, broker setup, and four drivers in 988 lines [^scout] [^db-drivers]. This pure move splits it by seam.

## Bounded Read Manifest

- `tools/benchmarks/apps/_db_drivers.py` after `t09` [^db-drivers]
- Importers found by `git grep -n "_db_drivers" -- tools src`

## Contracts & Edge Cases

- `db/core.py`: `WorldDriver`, `WorldRow` helpers, DSN helpers, broker transport resolvers, the shared loop-lock helper, `build_world_driver`.
- `db/seed.py`: `world_seed_rows` and every `seed_*` function. `db/sqlite.py`: both SQLite drivers. `db/postgres.py`: both Postgres drivers.
- `db/__init__.py` holds only a docstring; importers use full module paths.
- Delete `_db_drivers.py`. Update every importer, including `adapters/sql.py` (`normalize_sqlite_target`).
- No logic edits. Function-local imports keep their current position; `t23` resolves them.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Importers | `git grep -n "_db_drivers" -- tools src` | No match |
| Behavior | Two test files | Pass unchanged |

## Verification

```bash
uv run --no-sync ruff check tools/benchmarks && uv run --no-sync pytest src/py/tests/unit/tools/test_e2e_benchmarks.py src/py/tests/unit/tools/test_data_apps_native.py src/py/tests/unit/tools/test_data_apps_frameworks.py -q --tb=short
```

## Acceptance Criteria

- `tools/benchmarks/apps/_db_drivers.py` no longer exists.
- No module under `apps/db/` exceeds 500 lines.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^db-drivers]: `tools/benchmarks/apps/_db_drivers.py` — Benchmark world drivers.
