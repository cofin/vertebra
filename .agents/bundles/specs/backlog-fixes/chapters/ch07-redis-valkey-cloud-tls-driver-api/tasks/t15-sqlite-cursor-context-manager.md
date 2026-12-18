---
type: Task
id: "ch07:t15"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Add sync and async context managers to native SQLite cursors (#487)"
description: "Implement __enter__/__exit__ on SyncSQLiteCursor and __aenter__/__aexit__ on AsyncSQLiteCursor with matching _sqlite.pyi stubs."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-sqlite/src/cursor.rs:255-378"
  - "src/rs/vertebra-sqlite/src/cursor.rs:518-636"
  - "src/py/vertebra/_sqlite.pyi:214-260"
  - "src/py/vertebra/_sqlite.pyi:437-472"
  - "src/py/tests/unit/db/adapters/sqlite/test_cursor.py:1-120"
files:
  - src/rs/vertebra-sqlite/src/cursor.rs
  - src/py/vertebra/_sqlite.pyi
tests:
  - src/py/tests/unit/db/adapters/sqlite/test_cursor.py
estimated_loc: 90
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: sqlite-cursor-rs
    resource: repo:src/rs/vertebra-sqlite/src/cursor.rs::SyncSQLiteCursor
    title: "Native sync and async SQLite cursors"
tags:
  - sqlite
  - cursor
  - context-manager
completed_at: 2026-12-16T20:00:56Z
blocked_reason: null
---

# Task ch07:t15 — Add sync and async context managers to native SQLite cursors (#487)

## Objective & Scope Boundary

Add `__enter__`/`__exit__` to `SyncSQLiteCursor` and `__aenter__`/`__aexit__` to `AsyncSQLiteCursor` in `src/rs/vertebra-sqlite/src/cursor.rs`[^sqlite-cursor-rs] and `src/py/vertebra/_sqlite.pyi`. Covers the SQLite portion of GitHub issue `#487`.

## Bounded Read Manifest

- `src/rs/vertebra-sqlite/src/cursor.rs:255-378` (`SyncSQLiteCursor`)
- `src/rs/vertebra-sqlite/src/cursor.rs:518-636` (`AsyncSQLiteCursor`)
- `src/py/vertebra/_sqlite.pyi:214-260` and `437-472`
- `src/py/tests/unit/db/adapters/sqlite/test_cursor.py:1-120`

## Contracts & Edge Cases

- `SyncSQLiteCursor.__enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self>` returns `slf`; `__exit__` takes optional `(_exc_type, _exc_val, _exc_tb)`, calls `self.close()`, and returns `false` (never suppressing exceptions).
- `AsyncSQLiteCursor.__aenter__` returns a ready awaitable resolving to `self`; `__aexit__` takes optional `(_exc_type, _exc_val, _exc_tb)`, calls `self.close(py)` (awaitable returning `None` / `False`), and closes the cursor reliably on normal exit and exception exit.
- Declare `__enter__`, `__exit__`, `__aenter__`, and `__aexit__` in `src/py/vertebra/_sqlite.pyi` so `stubtest` and `mypy` pass cleanly.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/sqlite/test_cursor.py` with `@pytest.mark.parametrize("raise_exc", [False, True])` tests verifying `with` on `SyncSQLiteCursor` and `async with` on `AsyncSQLiteCursor` mark the cursor closed on exit and propagate exceptions.

## Verification

```bash
make dev-ext EXT=sqlite && uv run --no-sync python -m mypy.stubtest vertebra._sqlite && uv run --no-sync ruff check src/py/vertebra/_sqlite.pyi src/py/tests/unit/db/adapters/sqlite/test_cursor.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/sqlite/test_cursor.py -q --tb=short
```

## Acceptance Criteria

- Issue `#487` SQLite cursor context manager criteria pass with `stubtest` and `test_cursor.py` green.
