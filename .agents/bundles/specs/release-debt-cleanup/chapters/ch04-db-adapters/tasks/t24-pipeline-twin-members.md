---
type: Task
id: "ch04-db-adapters:t24"
chapter_id: ch04-db-adapters
title: "Share members with no I/O in pipeline twins"
description: "Add a private base per pipeline module for identical no-I/O members of the Sync and Async pipeline classes in mysql, mssql, oracle, duckdb, and sqlite."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/mysql/pipeline.py::SyncMySQLPipeline"
  - "src/py/vertebra/db/adapters/mssql/pipeline.py::SyncMSSQLPipeline"
  - "src/py/vertebra/db/adapters/oracle/pipeline.py::SyncOraclePipeline"
  - "src/py/vertebra/db/adapters/duckdb/pipeline.py::SyncDuckDBPipeline"
  - "src/py/vertebra/db/adapters/sqlite/pipeline.py::SyncSQLitePipeline"
files:
  - src/py/vertebra/db/adapters/mysql/pipeline.py
  - src/py/vertebra/db/adapters/mssql/pipeline.py
  - src/py/vertebra/db/adapters/oracle/pipeline.py
  - src/py/vertebra/db/adapters/duckdb/pipeline.py
  - src/py/vertebra/db/adapters/sqlite/pipeline.py
tests:
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_sqlite_driver.py
estimated_loc: 200
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: dc62276f
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: dc62276f
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - pipelines
  - twins
---

# Share members with no I/O in pipeline twins

## Objective & Scope Boundary

Apply the shared-base rule to the same-file pipeline twins. Class `equivalent`. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- Each `Sync*Pipeline` and `Async*Pipeline` pair.

## Contracts & Edge Cases

- Each module gets a private `_<Engine>PipelineBase` above the two public classes, holding `__init__`, queueing, and properties that match.
- Move a member only when its sync and async bodies match after stripping docstrings and contain no `await` and no client call. Members that differ only by `await` stay in both classes.
- Postgres pipelines belong to `t25`.
- Public class names and `__all__` stay unchanged.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Queue then run | two statements | Same results per engine |
| Empty pipeline | run with nothing queued | Same result as before |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_mysql_driver.py src/py/tests/unit/db/test_mssql_driver.py src/py/tests/unit/db/test_oracle_adapter.py src/py/tests/unit/db/test_duckdb_driver.py src/py/tests/unit/db/test_sqlite_driver.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/mysql/pipeline.py src/py/vertebra/db/adapters/mssql/pipeline.py src/py/vertebra/db/adapters/oracle/pipeline.py src/py/vertebra/db/adapters/duckdb/pipeline.py src/py/vertebra/db/adapters/sqlite/pipeline.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/mysql/pipeline.py src/py/vertebra/db/adapters/mssql/pipeline.py src/py/vertebra/db/adapters/oracle/pipeline.py src/py/vertebra/db/adapters/duckdb/pipeline.py src/py/vertebra/db/adapters/sqlite/pipeline.py && uv run --no-sync mypy src/py/vertebra/db/adapters/mysql/pipeline.py src/py/vertebra/db/adapters/mssql/pipeline.py src/py/vertebra/db/adapters/oracle/pipeline.py src/py/vertebra/db/adapters/duckdb/pipeline.py src/py/vertebra/db/adapters/sqlite/pipeline.py
```

## Acceptance Criteria

- No identical no-I/O method remains in both pipeline classes of any listed module.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
