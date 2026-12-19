---
type: Task
id: "t09"
chapter_id: ch02-drivers-and-runtime
title: "Preserve UTC across DuckDB cursor fetches"
description: "Preserve UTC across DuckDB cursor fetches."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t08"]
read_set: ["src/rs/vertebra-duckdb/src/exec.rs::collect_rows","src/rs/vertebra-duckdb/src/cursor.rs::cell_to_py","src/py/tests/unit/db/adapters/duckdb/test_cursor.py:1-35"]
files: ["src/rs/vertebra-duckdb/src/exec.rs"]
tests: ["src/py/tests/unit/db/adapters/duckdb/test_cursor.py"]
estimated_loc: 95
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 60b9a1b1
sources:
  - id: duckdb-fetch
    resource: "repo:src/rs/vertebra-duckdb/src/exec.rs::collect_rows"
    title: "Preserve UTC across DuckDB cursor fetches"
tags: [compatibility]
---
# Preserve UTC across DuckDB cursor fetches

## Objective & Scope Boundary

Preserve UTC across DuckDB cursor fetches.[^duckdb-fetch] Preserve unrelated driver defaults.

## Bounded Read Manifest

- `src/rs/vertebra-duckdb/src/exec.rs::collect_rows`
- `src/rs/vertebra-duckdb/src/cursor.rs::cell_to_py`
- `src/py/tests/unit/db/adapters/duckdb/test_cursor.py:1-35`

## Contracts & Edge Cases

Use ColumnHint::Nested with cloned Arrow nested type metadata in collect_rows as for point queries. Keep empty hints for plain scalar schemas. Never infer zone from values or connection time zone.

## Test Matrix

Read mixed TIMESTAMP and TIMESTAMPTZ children with fetchone, fetchmany and fetchall. Compare UTC awareness and microseconds across list, array, struct and map shapes, including a null first row and empty result.

## Verification

```sh
gmake dev-ext EXT=duckdb && gmake duckdb-test
uv run --no-sync ruff check src/py/tests/unit/db/adapters/duckdb/test_cursor.py
```

## Acceptance Criteria

- [x] Read mixed TIMESTAMP and TIMESTAMPTZ children with fetchone, fetchmany and fetchall.
- [x] Run the listed checks and identify any skipped live cases.
