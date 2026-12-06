---
type: Task
id: "ch04-db-adapters:t21"
chapter_id: ch04-db-adapters
title: "Shared RESP base and sync driver bodies"
description: "Create db/adapters/_resp_driver.py with _RESPDriverBase and _SyncRESPDriverBase, and move identical members of SyncRedisDriver and SyncValkeyDriver into them."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/redis/_sync.py::SyncRedisDriver"
  - "src/py/vertebra/db/adapters/valkey/_sync.py::SyncValkeyDriver"
  - "src/py/vertebra/db/adapters/redis/_async.py::AsyncRedisDriver"
  - "src/py/vertebra/db/adapters/valkey/_async.py::AsyncValkeyDriver"
  - "src/py/vertebra/db/driver/_resp.py::BaseRESPConfig"
files:
  - src/py/vertebra/db/adapters/_resp_driver.py
  - src/py/vertebra/db/adapters/redis/_sync.py
  - src/py/vertebra/db/adapters/valkey/_sync.py
tests:
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
estimated_loc: 300
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - redis
  - valkey
  - deduplication
---

# Shared RESP base and sync driver bodies

## Objective & Scope Boundary

Lift bodies that Redis and Valkey copy into one module, following the existing `db/driver/_resp_queue.py` pattern. This task covers the base and sync drivers; `t22` covers async. Class `equivalent`. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- All four RESP driver classes, to identify members shared across engine and mode.
- `BaseRESPConfig` in `db/driver/_resp.py` (ch03-owned; read only).

## Contracts & Edge Cases

- `class _RESPDriverBase[ConfigT: BaseRESPConfig](CommonDriverMixin[ConfigT])` with `__slots__ = ()` holds members identical across all four drivers with no I/O.
- `class _SyncRESPDriverBase[ConfigT: BaseRESPConfig](_RESPDriverBase[ConfigT])` holds sync bodies identical between `SyncRedisDriver` and `SyncValkeyDriver`, such as `scan` and `set`.
- Engine-specific members, such as the native module name and auth rejection check, stay on the engine driver or come from a class variable.
- `hash_slot` static methods stay on the engine drivers; `t38` handles alias removal.
- Public class names and `__all__` stay unchanged.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| scan | fake client with cursor pages | Same keys on Redis and Valkey |
| Token refresh | expired IAM token | Same refresh on both |
| MRO | `SyncValkeyDriver.__mro__` | `_SyncRESPDriverBase` first |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_redis_valkey_driver.py src/py/tests/unit/db/test_redis_valkey_resp3.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/_resp_driver.py src/py/vertebra/db/adapters/redis/_sync.py src/py/vertebra/db/adapters/valkey/_sync.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/_resp_driver.py src/py/vertebra/db/adapters/redis/_sync.py src/py/vertebra/db/adapters/valkey/_sync.py && uv run --no-sync mypy src/py/vertebra/db/adapters/_resp_driver.py src/py/vertebra/db/adapters/redis/_sync.py src/py/vertebra/db/adapters/valkey/_sync.py
```

## Acceptance Criteria

- No method body is identical between `redis/_sync.py` and `valkey/_sync.py`.
- Listed tests pass unchanged.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
