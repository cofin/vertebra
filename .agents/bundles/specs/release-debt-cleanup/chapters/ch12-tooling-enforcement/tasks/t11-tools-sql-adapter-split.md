---
type: Task
id: "ch12-tooling-enforcement:t11"
chapter_id: ch12-tooling-enforcement
title: "Split SQL adapter benchmarks per engine"
description: "Pure move of tools/benchmarks/adapters/sql.py into an adapters/sql/ package with one module per engine plus shared helpers and the CLI."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch12-tooling-enforcement:t10"
read_set:
  - "tools/benchmarks/adapters/sql.py"
  - "tools/benchmarks/adapters/__init__.py"
files:
  - "tools/benchmarks/adapters/sql.py"
  - "tools/benchmarks/adapters/sql/__init__.py"
  - "tools/benchmarks/adapters/sql/__main__.py"
  - "tools/benchmarks/adapters/sql/common.py"
  - "tools/benchmarks/adapters/sql/postgres.py"
  - "tools/benchmarks/adapters/sql/sqlite.py"
  - "tools/benchmarks/adapters/sql/duckdb.py"
  - "tools/benchmarks/adapters/sql/mysql.py"
  - "tools/benchmarks/adapters/sql/oracle.py"
  - "tools/benchmarks/adapters/sql/mssql.py"
  - "tools/benchmarks/adapters/sql/gcp.py"
  - "tools/benchmarks/adapters/sql/sqlalchemy.py"
  - "tools/benchmarks/adapters/sql/sqlspec.py"
  - "tools/benchmarks/adapters/sql/advanced_alchemy.py"
  - "tools/benchmarks/adapters/sql/comparators.py"
  - "tools/benchmarks/adapters/sql/cli.py"
  - "src/py/tests/unit/tools/test_adapter_benchmarks_sql.py"
  - "src/py/tests/unit/tools/test_e2e_benchmarks.py"
tests:
  - "src/py/tests/unit/tools/test_adapter_benchmarks_sql.py"
  - "src/py/tests/unit/tools/test_e2e_benchmarks.py"
estimated_loc: 1900
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: f4f8cb57
last_reviewed_commit: null
verification_evidence: "tools/benchmarks/adapters/sql/*.py all <= 248 lines; 71 passed; 22/22 __all__ exports verified"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: f4f8cb57
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: sql-adapter
    resource: tools/benchmarks/adapters/sql.py
    title: "SQL adapter benchmark capture functions"
tags:
  - tools
  - layout
  - move
---

# Split SQL adapter benchmarks per engine

## Objective & Scope Boundary

`adapters/sql.py` holds one 100-190 line capture function per engine in 1,897 lines [^scout] [^sql-adapter]. This pure move splits it per engine.

## Bounded Read Manifest

- `tools/benchmarks/adapters/sql.py` public `capture_*_report` functions, `check_report_against_comparators`, `main`, and private helpers [^sql-adapter]
- `git grep -n -E "adapters\.sql|adapters import sql|adapters/sql" -- tools src Makefile .github docs`

## Contracts & Edge Cases

- `common.py`: `_utc_now_iso`, `_validate_sampling`, `_strip_vtb_dialect_suffix`, and any helper shared by two engines.
- One module per engine holds its `capture_*_report` and its private helpers. `gcp.py` holds Spanner and BigQuery.
- `comparators.py`: `check_report_against_comparators`, `_format_comparator_outcome`. `cli.py`: `_build_parser`, `main`. `__main__.py` calls `cli.main` only when a `-m tools.benchmarks.adapters.sql` caller exists.
- `__init__.py` re-exports the names listed in the old `__all__` so `tools.benchmarks.adapters.sql` importers keep working.
- No logic edits.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Public names | `from tools.benchmarks.adapters.sql import capture_sqlite_report` | Resolves |
| Tests | Two test files | Pass unchanged |

## Verification

```bash
uv run --no-sync ruff check tools/benchmarks && uv run --no-sync pytest src/py/tests/unit/tools/test_adapter_benchmarks_sql.py src/py/tests/unit/tools/test_e2e_benchmarks.py -q --tb=short
```

## Acceptance Criteria

- `tools/benchmarks/adapters/sql.py` no longer exists and no module in `adapters/sql/` exceeds 400 lines.
- The old `__all__` names import from the package.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^sql-adapter]: `tools/benchmarks/adapters/sql.py` — SQL adapter benchmark capture functions.
