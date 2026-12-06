---
type: Task
id: "ch04-db-adapters:t14"
chapter_id: ch04-db-adapters
title: "Spanner driver base and generic run_in_transaction"
description: "Add _SpannerDriverBase, make run_in_transaction generic over the callback result, delete 20 casts in spanner/queue.py, and delete _ = kwargs lines."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/spanner/_sync.py::SyncSpannerDriver.run_in_transaction"
  - "src/py/vertebra/db/adapters/spanner/_async.py::AsyncSpannerDriver.run_in_transaction"
  - "src/py/vertebra/db/adapters/spanner/_sync.py::SyncSpannerDriver"
  - "src/py/vertebra/db/adapters/spanner/_async.py::AsyncSpannerDriver"
  - "src/py/vertebra/db/adapters/spanner/queue.py::SyncSpannerQueueStore"
files:
  - src/py/vertebra/db/adapters/spanner/_base.py
  - src/py/vertebra/db/adapters/spanner/_sync.py
  - src/py/vertebra/db/adapters/spanner/_async.py
  - src/py/vertebra/db/adapters/spanner/queue.py
tests:
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
estimated_loc: 260
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: a79ad71c
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: a79ad71c
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - spanner
  - twins
  - typing
---

# Spanner driver base and generic `run_in_transaction`

## Objective & Scope Boundary

Share no-I/O Spanner driver members and type `run_in_transaction` so queue code needs no `cast()`. Class `equivalent`. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- Both Spanner driver classes.
- The 20 `cast(` calls in `spanner/queue.py`.

## Contracts & Edge Cases

- Base shape follows chapter spec section 2.1: `class _SpannerDriverBase(CommonDriverMixin[SpannerConfig])` with `__slots__ = ()`, listed first in both driver bases.
- Move a member only when its sync and async bodies match after stripping docstrings and contain no `await` and no client call. Members that differ only by `await` stay in both classes.
- Sync: `def run_in_transaction[T](self, fn: Callable[[SyncSpannerTransaction], T], *, ...) -> T`.
- Async: `async def run_in_transaction[T](self, fn: Callable[[AsyncSpannerTransaction], Awaitable[T] | T], *, ...) -> T`. The existing `inspect.isawaitable` check on the user callback stays.
- Delete every `cast()` around `run_in_transaction` results in `spanner/queue.py`; drop `cast` from its imports if unused.
- Delete every `_ = kwargs` line in the listed driver files; keep the `**kwargs` parameters, which the base driver interface declares.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Typed result | `fn` returning `bool` | mypy infers `bool` with no cast |
| Abort retry | fake raising `Aborted` once | Retries as before |
| Async sync-callback | plain function to async driver | Works as before |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_spanner.py src/py/tests/unit/db/test_spanner_queue_and_cdc.py src/py/tests/unit/db/test_db_unified_driver_contracts.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/spanner/_base.py src/py/vertebra/db/adapters/spanner/_sync.py src/py/vertebra/db/adapters/spanner/_async.py src/py/vertebra/db/adapters/spanner/queue.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/spanner/_base.py src/py/vertebra/db/adapters/spanner/_sync.py src/py/vertebra/db/adapters/spanner/_async.py src/py/vertebra/db/adapters/spanner/queue.py && uv run --no-sync mypy src/py/vertebra/db/adapters/spanner/_base.py src/py/vertebra/db/adapters/spanner/_sync.py src/py/vertebra/db/adapters/spanner/_async.py src/py/vertebra/db/adapters/spanner/queue.py
```

## Acceptance Criteria

- `git grep -c 'cast(' src/py/vertebra/db/adapters/spanner/queue.py` is `0`.
- No identical no-I/O method remains in both driver files.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
