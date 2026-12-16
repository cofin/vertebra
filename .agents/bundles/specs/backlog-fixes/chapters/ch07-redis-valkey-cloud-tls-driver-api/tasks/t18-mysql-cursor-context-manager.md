---
type: Task
id: "ch07:t18"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Add async context manager to AsyncMySQLCursor (#487)"
description: "Implement __aenter__/__aexit__ on AsyncMySQLCursor in vertebra-mysql and update _mysql.pyi."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-mysql/src/cursor.rs:800-835"
  - "src/rs/vertebra-mysql/src/cursor.rs:970-1000"
  - "src/py/vertebra/_mysql.pyi:306-327"
  - "src/py/tests/unit/db/adapters/mysql/test_cursor.py:1-120"
files:
  - src/rs/vertebra-mysql/src/cursor.rs
  - src/py/vertebra/_mysql.pyi
tests:
  - src/py/tests/unit/db/adapters/mysql/test_cursor.py
estimated_loc: 65
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: mysql-cursor-rs
    resource: repo:src/rs/vertebra-mysql/src/cursor.rs::AsyncMySQLCursor
    title: "Native async MySQL cursor"
tags:
  - mysql
  - cursor
  - context-manager
completed_at: 2026-12-16T20:05:41Z
blocked_reason: null
---

# Task ch07:t18 — Add async context manager to AsyncMySQLCursor (#487)

## Objective & Scope Boundary

Add `__aenter__`/`__aexit__` to `AsyncMySQLCursor` in `src/rs/vertebra-mysql/src/cursor.rs`[^mysql-cursor-rs] (matching existing `__enter__`/`__exit__` on `SyncMySQLCursor`) and update `src/py/vertebra/_mysql.pyi`. Covers the MySQL portion of GitHub issue `#487`.

## Bounded Read Manifest

- `src/rs/vertebra-mysql/src/cursor.rs:800-835` (`SyncMySQLCursor.__enter__`, `AsyncMySQLCursor`)
- `src/rs/vertebra-mysql/src/cursor.rs:970-1000` (`AsyncMySQLCursor.close`)
- `src/py/vertebra/_mysql.pyi:306-327`
- `src/py/tests/unit/db/adapters/mysql/test_cursor.py:1-120`

## Contracts & Edge Cases

- `AsyncMySQLCursor.__aenter__` returns a ready awaitable resolving to `self`; `__aexit__` delegates to `self.close(py)` (returning `False` on completion) so `async with` closes the cursor reliably even on exception.
- Declare `__aenter__` and `__aexit__` on `AsyncMySQLCursor` in `src/py/vertebra/_mysql.pyi`.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/mysql/test_cursor.py` with `@pytest.mark.parametrize("raise_exc", [False, True])` tests verifying `async with` closes `AsyncMySQLCursor` and propagates exceptions.

## Verification

```bash
make dev-ext EXT=mysql && uv run --no-sync python -m mypy.stubtest vertebra._mysql && uv run --no-sync ruff check src/py/vertebra/_mysql.pyi src/py/tests/unit/db/adapters/mysql/test_cursor.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/mysql/test_cursor.py -q --tb=short
```

## Acceptance Criteria

- Issue `#487` MySQL async cursor context manager criteria pass with `stubtest` and `test_cursor.py` green.
