---
type: Task
id: "ch07:t16"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Add sync and async context managers to native DuckDB cursors (#487)"
description: "Implement __enter__/__exit__ on SyncDuckDBCursor and __aenter__/__aexit__ on AsyncDuckDBCursor with matching _duckdb.pyi stubs."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-duckdb/src/cursor.rs:404-540"
  - "src/rs/vertebra-duckdb/src/cursor.rs:666-791"
  - "src/py/vertebra/_duckdb.pyi:212-255"
  - "src/py/vertebra/_duckdb.pyi:433-468"
  - "src/py/tests/unit/db/adapters/duckdb/test_cursor.py:1-120"
files:
  - src/rs/vertebra-duckdb/src/cursor.rs
  - src/py/vertebra/_duckdb.pyi
tests:
  - src/py/tests/unit/db/adapters/duckdb/test_cursor.py
estimated_loc: 90
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: duckdb-cursor-rs
    resource: repo:src/rs/vertebra-duckdb/src/cursor.rs::SyncDuckDBCursor
    title: "Native sync and async DuckDB cursors"
tags:
  - duckdb
  - cursor
  - context-manager
completed_at: 2026-12-16T20:02:36Z
blocked_reason: null
---

# Task ch07:t16 — Add sync and async context managers to native DuckDB cursors (#487)

## Objective & Scope Boundary

Add `__enter__`/`__exit__` to `SyncDuckDBCursor` and `__aenter__`/`__aexit__` to `AsyncDuckDBCursor` in `src/rs/vertebra-duckdb/src/cursor.rs`[^duckdb-cursor-rs] and `src/py/vertebra/_duckdb.pyi`. Covers the DuckDB portion of GitHub issue `#487`.

## Bounded Read Manifest

- `src/rs/vertebra-duckdb/src/cursor.rs:404-540` (`SyncDuckDBCursor`)
- `src/rs/vertebra-duckdb/src/cursor.rs:666-791` (`AsyncDuckDBCursor`)
- `src/py/vertebra/_duckdb.pyi:212-255` and `433-468`
- `src/py/tests/unit/db/adapters/duckdb/test_cursor.py:1-120`

## Contracts & Edge Cases

- `SyncDuckDBCursor.__enter__` returns `self`; `__exit__` calls `self.close()` and returns `false` without suppressing exceptions.
- `AsyncDuckDBCursor.__aenter__` returns a ready awaitable resolving to `self`; `__aexit__` delegates to `self.close(py)` (returning `False` on completion) so exiting `async with` closes the cursor reliably even on exception.
- Declare `__enter__`, `__exit__`, `__aenter__`, and `__aexit__` in `src/py/vertebra/_duckdb.pyi`.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/duckdb/test_cursor.py` with `@pytest.mark.parametrize("raise_exc", [False, True])` tests verifying `with` and `async with` close `SyncDuckDBCursor` and `AsyncDuckDBCursor` and re-raise exceptions.

## Verification

```bash
make dev-ext EXT=duckdb && uv run --no-sync python -m mypy.stubtest vertebra._duckdb && uv run --no-sync ruff check src/py/vertebra/_duckdb.pyi src/py/tests/unit/db/adapters/duckdb/test_cursor.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb/test_cursor.py -q --tb=short
```

## Acceptance Criteria

- Issue `#487` DuckDB cursor context manager criteria pass with `stubtest` and `test_cursor.py` green.
