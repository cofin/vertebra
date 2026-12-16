---
type: Task
id: "ch07:t20"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Add async context manager to AsyncBigQueryCursor (#487)"
description: "Implement __aenter__/__aexit__ on AsyncBigQueryCursor in vertebra-bigquery and update _bigquery.pyi."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch07:t09"
read_set:
  - "src/rs/vertebra-bigquery/src/cursor.rs:650-690"
  - "src/rs/vertebra-bigquery/src/cursor.rs:820-850"
  - "src/py/vertebra/_bigquery.pyi:363-399"
  - "src/py/tests/unit/db/adapters/bigquery/test_cursor.py:1-120"
files:
  - src/rs/vertebra-bigquery/src/cursor.rs
  - src/py/vertebra/_bigquery.pyi
tests:
  - src/py/tests/unit/db/adapters/bigquery/test_cursor.py
estimated_loc: 65
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: bq-cursor-rs
    resource: repo:src/rs/vertebra-bigquery/src/cursor.rs::AsyncBigQueryCursor
    title: "Native async BigQuery cursor"
tags:
  - bigquery
  - cursor
  - context-manager
completed_at: 2026-12-16T20:58:13Z
blocked_reason: null
---

# Task ch07:t20 — Add async context manager to AsyncBigQueryCursor (#487)

## Objective & Scope Boundary

Add `__aenter__`/`__aexit__` to `AsyncBigQueryCursor` in `src/rs/vertebra-bigquery/src/cursor.rs`[^bq-cursor-rs] (matching existing `__enter__`/`__exit__` on `SyncBigQueryCursor`) and update `src/py/vertebra/_bigquery.pyi`. Covers the BigQuery portion of GitHub issue `#487`.

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/src/cursor.rs:650-690` (`SyncBigQueryCursor.__enter__`, `AsyncBigQueryCursor`)
- `src/rs/vertebra-bigquery/src/cursor.rs:820-850` (`AsyncBigQueryCursor.close`)
- `src/py/vertebra/_bigquery.pyi:363-399`
- `src/py/tests/unit/db/adapters/bigquery/test_cursor.py:1-120`

## Contracts & Edge Cases

- `AsyncBigQueryCursor.__aenter__` returns a ready awaitable resolving to `self`; `__aexit__` delegates to `self.close(py)` (returning `False` on completion) so `async with` closes the cursor reliably even on exception.
- Declare `__aenter__` and `__aexit__` on `AsyncBigQueryCursor` in `src/py/vertebra/_bigquery.pyi`.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/bigquery/test_cursor.py` with `@pytest.mark.parametrize("raise_exc", [False, True])` tests verifying `async with` closes `AsyncBigQueryCursor` and propagates exceptions.

## Verification

```bash
make dev-ext EXT=bigquery && uv run --no-sync python -m mypy.stubtest vertebra._bigquery && uv run --no-sync ruff check src/py/vertebra/_bigquery.pyi src/py/tests/unit/db/adapters/bigquery/test_cursor.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/bigquery/test_cursor.py -q --tb=short
```

## Acceptance Criteria

- Issue `#487` BigQuery async cursor context manager criteria pass with `stubtest` and `test_cursor.py` green.
