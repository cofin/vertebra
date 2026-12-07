---
type: Task
id: "hotfix-v011-bugs:t08"
flow_id: hotfix-v011-bugs
title: "Compile DuckDB Vector FLOAT[N]/FLOAT[] DDL, distance functions, and Alembic reflection"
description: "Compile DuckDB Vector to FLOAT[N]/FLOAT[], add @compiles(_VectorDistance, duckdb) using array_* for fixed and list_* for unbounded vectors with CAST, and recognize DuckDB FLOAT[] types in Alembic hooks."
worksheet_format: compact
status: stable
state: completed
priority: P0
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlalchemy/types.py"
  - "src/py/vertebra/extensions/sqlalchemy/alembic/hooks.py"
files:
  - "src/py/vertebra/extensions/sqlalchemy/types.py"
  - "src/py/vertebra/extensions/sqlalchemy/alembic/hooks.py"
tests:
  - "src/py/tests/unit/extensions/sqlalchemy/test_types.py"
  - "src/py/tests/unit/extensions/sqlalchemy/test_alembic.py"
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
last_verified_commit: c55c66c7
last_reviewed_commit: c55c66c7
verification_evidence: "ruff/mypy/pyright 0 errors + 34 sqlalchemy types/alembic tests passed"
created_at: "2026-12-07T12:40:00Z"
updated_at: "2026-12-07T13:06:00Z"
commit: null
sources:
  - id: primary
    resource: src/py/vertebra/extensions/sqlalchemy/types.py
    title: "Primary implementation target"
tags:
  - hotfix
---

# Compile DuckDB Vector FLOAT[N]/FLOAT[] DDL, distance functions, and Alembic reflection

## Objective & Scope Boundary

Compile DuckDB Vector to FLOAT[N]/FLOAT[], add @compiles(_VectorDistance, duckdb) using array_* for fixed and list_* for unbounded vectors with CAST, and recognize DuckDB FLOAT[] types in Alembic hooks. [^primary].

## Acceptance Criteria

- Behavior fixed with targeted negative and regression unit tests passing cleanly under strict Ruff, Mypy, Pyright, and Clippy.

[^primary]: `src/py/vertebra/extensions/sqlalchemy/types.py` — Primary implementation target.
