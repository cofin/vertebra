---
type: Task
id: "hotfix-v011-bugs:t10"
flow_id: hotfix-v011-bugs
title: "Escape ADK LIKE/ILIKE wildcards across 7 adapters and add Spanner event table/index options"
description: "Add shared escape_like_pattern across BigQuery, DuckDB, MySQL, Oracle, Postgres, Spanner, and SQLite ADK memory stores with dialect-accurate ESCAPE clauses, and wire table_options/index_options into SpannerEventQueueStore DDL."
worksheet_format: compact
status: stable
state: completed
priority: P0
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlspec/_adk/_exec.py"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/memory.py"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/memory.py"
  - "src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/memory.py"
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/adk/memory.py"
  - "src/py/vertebra/extensions/sqlspec/adapters/postgres/adk/memory.py"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/memory.py"
  - "src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/memory.py"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py"
files:
  - "src/py/vertebra/extensions/sqlspec/_adk/_exec.py"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/memory.py"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/memory.py"
  - "src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/memory.py"
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/adk/memory.py"
  - "src/py/vertebra/extensions/sqlspec/adapters/postgres/adk/memory.py"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/memory.py"
  - "src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/memory.py"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py"
tests:
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py"
estimated_loc: 120
plan_revision: 1
plan_commit: 0e518262
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T13:06:00Z"
last_verified_commit: 20fc53d9
last_reviewed_commit: 20fc53d9
verification_evidence: "ruff/mypy/pyright 0 errors + 533 sqlspec adapter tests passed"
created_at: "2026-12-07T12:40:00Z"
updated_at: "2026-12-07T13:06:00Z"
commit: null
sources:
  - id: primary
    resource: src/py/vertebra/extensions/sqlspec/_adk/_exec.py
    title: "Primary implementation target"
tags:
  - hotfix
---

# Escape ADK LIKE/ILIKE wildcards across 7 adapters and add Spanner event table/index options

## Objective & Scope Boundary

Add shared escape_like_pattern across BigQuery, DuckDB, MySQL, Oracle, Postgres, Spanner, and SQLite ADK memory stores with dialect-accurate ESCAPE clauses, and wire table_options/index_options into SpannerEventQueueStore DDL. [^primary].

## Acceptance Criteria

- Behavior fixed with targeted negative and regression unit tests passing cleanly under strict Ruff, Mypy, Pyright, and Clippy.

[^primary]: `src/py/vertebra/extensions/sqlspec/_adk/_exec.py` — Primary implementation target.
