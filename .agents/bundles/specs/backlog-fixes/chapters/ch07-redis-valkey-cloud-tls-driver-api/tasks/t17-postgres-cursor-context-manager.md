---
type: Task
id: "ch07:t17"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Add sync and async context managers to native Postgres cursors (#487)"
description: "Implement __enter__/__exit__ on SyncPostgresCursor and __aenter__/__aexit__ on AsyncPostgresCursor with matching _postgres.pyi stubs."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-postgres/src/cursor.rs:724-915"
  - "src/rs/vertebra-postgres/src/cursor.rs:1724-2005"
  - "src/py/vertebra/_postgres.pyi:310-355"
  - "src/py/vertebra/_postgres.pyi:657-705"
  - "src/py/tests/unit/db/adapters/postgres/test_cursor.py:1-120"
files:
  - src/rs/vertebra-postgres/src/cursor.rs
  - src/py/vertebra/_postgres.pyi
tests:
  - src/py/tests/unit/db/adapters/postgres/test_cursor.py
estimated_loc: 100
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: pg-cursor-rs
    resource: repo:src/rs/vertebra-postgres/src/cursor.rs::SyncPostgresCursor
    title: "Native sync and async Postgres cursors"
tags:
  - postgres
  - cursor
  - context-manager
completed_at: 2026-12-16T20:01:02Z
blocked_reason: null
---

# Task ch07:t17 — Add sync and async context managers to native Postgres cursors (#487)

## Objective & Scope Boundary

Add `__enter__`/`__exit__` to `SyncPostgresCursor` and `__aenter__`/`__aexit__` to `AsyncPostgresCursor` in `src/rs/vertebra-postgres/src/cursor.rs`[^pg-cursor-rs] and `src/py/vertebra/_postgres.pyi`. Covers the Postgres portion of GitHub issue `#487`.

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/cursor.rs:724-915` (`SyncPostgresCursor`)
- `src/rs/vertebra-postgres/src/cursor.rs:1724-2005` (`AsyncPostgresCursor`)
- `src/py/vertebra/_postgres.pyi:310-355` and `657-705`
- `src/py/tests/unit/db/adapters/postgres/test_cursor.py:1-120`

## Contracts & Edge Cases

- `SyncPostgresCursor.__enter__` returns `self`; `__exit__` calls `self.close()` (releasing any open portal/cursor lease) and returns `false`.
- `AsyncPostgresCursor.__aenter__` returns an awaitable resolving to `self`; `__aexit__` delegates to `self.close(py)` (releasing any open portal/cursor lease cleanly even on exception) and returns `false`.
- Declare `__enter__`, `__exit__`, `__aenter__`, and `__aexit__` in `src/py/vertebra/_postgres.pyi`.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/postgres/test_cursor.py` with `@pytest.mark.parametrize("raise_exc", [False, True])` tests verifying `with` and `async with` close `SyncPostgresCursor` and `AsyncPostgresCursor` reliably.

## Verification

```bash
make dev-ext EXT=postgres && uv run --no-sync python -m mypy.stubtest vertebra._postgres && uv run --no-sync ruff check src/py/vertebra/_postgres.pyi src/py/tests/unit/db/adapters/postgres/test_cursor.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_cursor.py -q --tb=short
```

## Acceptance Criteria

- Issue `#487` Postgres cursor context manager criteria pass with `stubtest` and `test_cursor.py` green.
