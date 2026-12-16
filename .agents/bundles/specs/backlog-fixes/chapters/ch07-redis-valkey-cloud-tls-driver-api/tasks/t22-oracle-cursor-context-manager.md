---
type: Task
id: "ch07:t22"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Add async context manager to AsyncOracleCursor (#487)"
description: "Implement __aenter__/__aexit__ on AsyncOracleCursor in vertebra-oracle and update _oracle.pyi."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-oracle/src/cursor/asynch.rs:280-305"
  - "src/rs/vertebra-oracle/src/cursor/sync.rs:230-253"
  - "src/py/vertebra/_oracle.pyi:601-670"
  - "src/py/tests/unit/db/adapters/oracle/test_cursor.py:1-120"
files:
  - src/rs/vertebra-oracle/src/cursor/asynch.rs
  - src/py/vertebra/_oracle.pyi
tests:
  - src/py/tests/unit/db/adapters/oracle/test_cursor.py
estimated_loc: 65
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: oracle-cursor-rs
    resource: repo:src/rs/vertebra-oracle/src/cursor/asynch.rs::AsyncOracleCursor
    title: "Native async Oracle cursor"
tags:
  - oracle
  - cursor
  - context-manager
completed_at: 2026-12-16T20:10:50Z
blocked_reason: null
---

# Task ch07:t22 — Add async context manager to AsyncOracleCursor (#487)

## Objective & Scope Boundary

Add `__aenter__`/`__aexit__` to `AsyncOracleCursor` in `src/rs/vertebra-oracle/src/cursor/asynch.rs`[^oracle-cursor-rs] (matching existing `__enter__`/`__exit__` on `SyncOracleCursor`) and update `src/py/vertebra/_oracle.pyi`. Covers the Oracle portion of GitHub issue `#487`.

## Bounded Read Manifest

- `src/rs/vertebra-oracle/src/cursor/asynch.rs:280-305` (`AsyncOracleCursor.close`)
- `src/rs/vertebra-oracle/src/cursor/sync.rs:230-253` (`SyncOracleCursor.__enter__`, `__exit__`)
- `src/py/vertebra/_oracle.pyi:601-670`
- `src/py/tests/unit/db/adapters/oracle/test_cursor.py:1-120`

## Contracts & Edge Cases

- `AsyncOracleCursor.__aenter__` returns a ready awaitable resolving to `self`; `__aexit__` delegates to `self.close(py)` (returning `False` on completion) so `async with` closes the cursor reliably even on exception.
- Declare `__aenter__` and `__aexit__` on `AsyncOracleCursor` in `src/py/vertebra/_oracle.pyi`.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/oracle/test_cursor.py` with `@pytest.mark.parametrize("raise_exc", [False, True])` tests verifying `async with` closes `AsyncOracleCursor` and propagates exceptions.

## Verification

```bash
make dev-ext EXT=oracle && uv run --no-sync python -m mypy.stubtest vertebra._oracle && uv run --no-sync ruff check src/py/vertebra/_oracle.pyi src/py/tests/unit/db/adapters/oracle/test_cursor.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/oracle/test_cursor.py -q --tb=short
```

## Acceptance Criteria

- Issue `#487` Oracle async cursor context manager criteria pass with `stubtest` and `test_cursor.py` green.
