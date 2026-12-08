---
type: Task
id: "ch04-db-adapters:t20"
chapter_id: ch04-db-adapters
title: "SQLite driver base"
description: "Move identical no-I/O members of the SQLite drivers into _SQLiteDriverBase, keep config coercion, and delete _ = kwargs lines."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/sqlite/_sync.py::SyncSQLiteDriver"
  - "src/py/vertebra/db/adapters/sqlite/_async.py::AsyncSQLiteDriver"
  - "src/py/vertebra/db/adapters/sqlite/config.py::SQLiteConfig"
files:
  - src/py/vertebra/db/adapters/sqlite/_base.py
  - src/py/vertebra/db/adapters/sqlite/_sync.py
  - src/py/vertebra/db/adapters/sqlite/_async.py
tests:
  - src/py/tests/unit/db/test_sqlite_driver.py
estimated_loc: 220
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: e5919b2f
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: e5919b2f
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - sqlite
  - twins
  - hot-path
---

# SQLite driver base

## Objective & Scope Boundary

Create `_SQLiteDriverBase`. Class `equivalent`. Run `make bench-micro` before and after. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- Both SQLite driver classes and `SQLiteConfig` field types.

## Contracts & Edge Cases

- Base shape follows chapter spec section 2.1: `class _SQLiteDriverBase(CommonDriverMixin[SQLiteConfig])` with `__slots__ = ()`, listed first in both driver bases.
- Move a member only when its sync and async bodies match after stripping docstrings and contain no `await` and no client call. Members that differ only by `await` stay in both classes.
- Keep `int(self.config...)`, `bool(self.config...)`, and `str(self.config...)`. msgspec does not type-check `Struct` constructor arguments and the config has no `__post_init__` coercion for its fields, so the wrappers are the only coercion of public config input before the native call.
- Direct bound client methods stay bound per instance; no wrapper is added on the query path.
- Delete every `_ = kwargs` line in the listed driver files; keep the `**kwargs` parameters, which the base driver interface declares.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Open in memory | `SQLiteConfig()` | Same client arguments |
| Loose config types | A numeric `SQLiteConfig` field passed as a string or float | Same coerced value or error as before |
| Bench | `make bench-micro` | No regression beyond threshold |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/db/test_sqlite_driver.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/sqlite && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/sqlite && uv run --no-sync mypy src/py/vertebra/db/adapters/sqlite
make bench-micro
```

## Acceptance Criteria

- No identical no-I/O method remains in both driver files.
- No `_ = kwargs` line remains under `sqlite/`.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
