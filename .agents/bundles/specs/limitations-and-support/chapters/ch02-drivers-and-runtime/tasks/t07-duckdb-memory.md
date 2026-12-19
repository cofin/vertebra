---
type: Task
id: "t07"
chapter_id: ch02-drivers-and-runtime
title: "Share named DuckDB memory within the process"
description: "Share named DuckDB memory within the process."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner","src/rs/vertebra-duckdb/src/inner.rs:623-699","src/py/tests/unit/db/adapters/duckdb/test_driver.py:1-35"]
files:
  - "src/rs/vertebra-duckdb/src/inner.rs"
  - "src/py/vertebra/db/adapters/duckdb/config.py"
tests: ["src/py/tests/unit/db/adapters/duckdb/test_driver.py"]
estimated_loc: 205
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 60b9a1b1
sources:
  - id: duckdb-memory
    resource: "repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner"
    title: "Share named DuckDB memory within the process"
tags: [compatibility]
---
# Share named DuckDB memory within the process

## Objective & Scope Boundary

Share named DuckDB memory within the process.[^duckdb-memory] Preserve unrelated driver defaults.

## Bounded Read Manifest

- `src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner`
- `src/rs/vertebra-duckdb/src/inner.rs:623-699`
- `src/py/tests/unit/db/adapters/duckdb/test_driver.py:1-35`

## Contracts & Edge Cases

Handle :memory:<name> before file opening. Use a process-local mutex over a name to weak seed registry. Each live pool retains an Arc to a mutex-protected in-memory Connection. Create once under lock and use try_clone for independent sessions. Reject conflicting engine flags or custom settings for a live name. Release on close_all and drop, prune expired entries on lookup and never cache failed opens. Keep empty and :memory: private and ordinary paths persistent.

Update `DuckDBConfig.pool_key()` (`duckdb/config.py:295-300`) so `:memory:<name>` is not passed to `os.path.abspath()`. Compare canonical `BTreeMap` engine settings in `inner.rs` and drop `Arc<NamedMemorySeed>` without re-locking the global registry.

## Test Matrix

Open the same name twice in a temporary working directory and read committed rows across sessions without creating files. Verify different names, anonymous databases, concurrent opens, closing one handle, last-close reset, conflicting settings and ordinary file persistence.

## Verification

```sh
gmake dev-ext EXT=duckdb && gmake duckdb-test
uv run --no-sync ruff check src/py/tests/unit/db/adapters/duckdb/test_driver.py
```

## Acceptance Criteria

- [ ] Open the same name twice in a temporary working directory and read committed rows across sessions without creating files.
- [ ] Run the listed checks and identify any skipped live cases.
