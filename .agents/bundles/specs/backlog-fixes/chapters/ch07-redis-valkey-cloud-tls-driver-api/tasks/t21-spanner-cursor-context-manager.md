---
type: Task
id: "ch07:t21"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Add async context manager to AsyncSpannerCursor (#487)"
description: "Implement __aenter__/__aexit__ on AsyncSpannerCursor in vertebra-spanner and update _spanner.pyi."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch07:t11"
read_set:
  - "src/rs/vertebra-spanner/src/cursor.rs:770-810"
  - "src/rs/vertebra-spanner/src/cursor.rs:930-960"
  - "src/py/vertebra/_spanner.pyi:120-168"
  - "src/py/tests/unit/db/adapters/spanner/test_cursor.py:1-120"
files:
  - src/rs/vertebra-spanner/src/cursor.rs
  - src/py/vertebra/_spanner.pyi
tests:
  - src/py/tests/unit/db/adapters/spanner/test_cursor.py
estimated_loc: 65
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: spanner-cursor-rs
    resource: repo:src/rs/vertebra-spanner/src/cursor.rs::AsyncSpannerCursor
    title: "Native async Spanner cursor"
tags:
  - spanner
  - cursor
  - context-manager
completed_at: 2026-12-16T20:24:21Z
blocked_reason: null
---

# Task ch07:t21 — Add async context manager to AsyncSpannerCursor (#487)

## Objective & Scope Boundary

Add `__aenter__`/`__aexit__` to `AsyncSpannerCursor` in `src/rs/vertebra-spanner/src/cursor.rs`[^spanner-cursor-rs] (matching existing `__enter__`/`__exit__` on `SyncSpannerCursor`) and update `src/py/vertebra/_spanner.pyi`. Covers the Spanner portion of GitHub issue `#487`.

## Bounded Read Manifest

- `src/rs/vertebra-spanner/src/cursor.rs:770-810` (`SyncSpannerCursor.__enter__`, `AsyncSpannerCursor`)
- `src/rs/vertebra-spanner/src/cursor.rs:930-960` (`AsyncSpannerCursor.close`)
- `src/py/vertebra/_spanner.pyi:120-168`
- `src/py/tests/unit/db/adapters/spanner/test_cursor.py:1-120`

## Contracts & Edge Cases

- `AsyncSpannerCursor.__aenter__` returns a ready awaitable resolving to `self`; `__aexit__` delegates to `self.close(py)` (returning `False` on completion) so `async with` closes the cursor reliably even on exception.
- Declare `__aenter__` and `__aexit__` on `AsyncSpannerCursor` in `src/py/vertebra/_spanner.pyi`.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/spanner/test_cursor.py` with `@pytest.mark.parametrize("raise_exc", [False, True])` tests verifying `async with` closes `AsyncSpannerCursor` and propagates exceptions.

## Verification

```bash
make dev-ext EXT=spanner && uv run --no-sync python -m mypy.stubtest vertebra._spanner && uv run --no-sync ruff check src/py/vertebra/_spanner.pyi src/py/tests/unit/db/adapters/spanner/test_cursor.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/spanner/test_cursor.py -q --tb=short
```

## Acceptance Criteria

- Issue `#487` Spanner async cursor context manager criteria pass with `stubtest` and `test_cursor.py` green.
