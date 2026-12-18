---
type: Task
id: "ch07:t19"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Add async context manager to AsyncMSSQLCursor (#487)"
description: "Implement __aenter__/__aexit__ on AsyncMSSQLCursor in vertebra-mssql and update _mssql.pyi."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-mssql/src/cursor.rs:515-555"
  - "src/rs/vertebra-mssql/src/cursor.rs:685-715"
  - "src/py/vertebra/_mssql.pyi:252-273"
  - "src/py/tests/unit/db/adapters/mssql/test_cursor.py:1-120"
files:
  - src/rs/vertebra-mssql/src/cursor.rs
  - src/py/vertebra/_mssql.pyi
tests:
  - src/py/tests/unit/db/adapters/mssql/test_cursor.py
estimated_loc: 65
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: mssql-cursor-rs
    resource: repo:src/rs/vertebra-mssql/src/cursor.rs::AsyncMSSQLCursor
    title: "Native async MSSQL cursor"
tags:
  - mssql
  - cursor
  - context-manager
completed_at: 2026-12-16T20:10:01Z
blocked_reason: null
---

# Task ch07:t19 — Add async context manager to AsyncMSSQLCursor (#487)

## Objective & Scope Boundary

Add `__aenter__`/`__aexit__` to `AsyncMSSQLCursor` in `src/rs/vertebra-mssql/src/cursor.rs`[^mssql-cursor-rs] (matching existing `__enter__`/`__exit__` on `SyncMSSQLCursor`) and update `src/py/vertebra/_mssql.pyi`. Covers the SQL Server portion of GitHub issue `#487`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/cursor.rs:515-555` (`SyncMSSQLCursor.__enter__`, `AsyncMSSQLCursor`)
- `src/rs/vertebra-mssql/src/cursor.rs:685-715` (`AsyncMSSQLCursor.close`)
- `src/py/vertebra/_mssql.pyi:252-273`
- `src/py/tests/unit/db/adapters/mssql/test_cursor.py:1-120`

## Contracts & Edge Cases

- `AsyncMSSQLCursor.__aenter__` returns a ready awaitable resolving to `self`; `__aexit__` delegates to `self.close(py)` (returning `False` on completion) so `async with` closes the cursor reliably even on exception.
- Declare `__aenter__` and `__aexit__` on `AsyncMSSQLCursor` in `src/py/vertebra/_mssql.pyi`.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/mssql/test_cursor.py` with `@pytest.mark.parametrize("raise_exc", [False, True])` tests verifying `async with` closes `AsyncMSSQLCursor` and propagates exceptions.

## Verification

```bash
make dev-ext EXT=mssql && uv run --no-sync python -m mypy.stubtest vertebra._mssql && uv run --no-sync ruff check src/py/vertebra/_mssql.pyi src/py/tests/unit/db/adapters/mssql/test_cursor.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/mssql/test_cursor.py -q --tb=short
```

## Acceptance Criteria

- Issue `#487` MSSQL async cursor context manager criteria pass with `stubtest` and `test_cursor.py` green.
