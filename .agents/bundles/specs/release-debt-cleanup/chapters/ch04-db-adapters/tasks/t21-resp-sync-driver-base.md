---
type: Task
id: "ch04-db-adapters:t21"
chapter_id: ch04-db-adapters
title: "Shared RESP sync and async driver bases"
description: "Create db/driver/_resp_driver.py with _RESPDriverBase, _SyncRESPDriverBase, and _AsyncRESPDriverBase, and move identical Redis and Valkey driver bodies into them."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/redis/_sync.py::SyncRedisDriver"
  - "src/py/vertebra/db/adapters/valkey/_sync.py::SyncValkeyDriver"
  - "src/py/vertebra/db/adapters/redis/_async.py::AsyncRedisDriver"
  - "src/py/vertebra/db/adapters/valkey/_async.py::AsyncValkeyDriver"
  - "src/py/vertebra/db/adapters/valkey/_async.py::_AsyncValkeySubscriptionStream"
  - "src/py/vertebra/db/driver/_resp.py::BaseRESPConfig"
files:
  - src/py/vertebra/db/driver/_resp_driver.py
  - src/py/vertebra/db/adapters/redis/_sync.py
  - src/py/vertebra/db/adapters/valkey/_sync.py
  - src/py/vertebra/db/adapters/redis/_async.py
  - src/py/vertebra/db/adapters/valkey/_async.py
tests:
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
estimated_loc: 560
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: cef19343
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: cef19343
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

# Shared RESP sync and async driver bases

## Objective & Scope Boundary

Lift all sync and async driver bodies that Redis and Valkey copy verbatim into one shared module `db/driver/_resp_driver.py`, following the existing `db/driver/_resp_queue.py` pattern. Class `equivalent`. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- All four RESP driver classes (`SyncRedisDriver`, `SyncValkeyDriver`, `AsyncRedisDriver`, `AsyncValkeyDriver`) and `_AsyncValkeySubscriptionStream`.
- `BaseRESPConfig` in `db/driver/_resp.py` (ch03-owned; read only).

## Contracts & Edge Cases

- `class _RESPDriverBase[ConfigT: BaseRESPConfig](CommonDriverMixin[ConfigT])` with `__slots__ = ()` holds members identical across all four drivers with no I/O.
- `class _SyncRESPDriverBase[ConfigT: BaseRESPConfig](_RESPDriverBase[ConfigT])` holds sync bodies identical between `SyncRedisDriver` and `SyncValkeyDriver`, such as `scan` and `set`.
- `class _AsyncRESPDriverBase[ConfigT: BaseRESPConfig](_RESPDriverBase[ConfigT])` holds async bodies identical between `AsyncRedisDriver` and `AsyncValkeyDriver`.
- Engine-specific members, such as the native module name and auth rejection check, stay on the engine driver or come from a class variable.
- `_AsyncValkeySubscriptionStream` stays in `valkey/_async.py` unless Redis has an identical class.
- `hash_slot` static methods stay on the engine drivers; `t38` handles alias removal.
- Private `_ensure_token_*` and `_apply_token_*` methods move into `_SyncRESPDriverBase`/`_AsyncRESPDriverBase`; `t32` drops their `_sync`/`_async` suffixes.
- Public class names and `__all__` stay unchanged.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Sync and async scan | fake sync/async client with cursor pages | Same keys on Redis and Valkey |
| Token refresh | expired IAM token | Same refresh on both engines in sync and async |
| Subscription stream | Valkey pub/sub | Same messages |
| MRO | `SyncValkeyDriver.__mro__`, `AsyncValkeyDriver.__mro__` | `_SyncRESPDriverBase` / `_AsyncRESPDriverBase` first |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_redis_valkey_driver.py src/py/tests/unit/db/test_redis_valkey_resp3.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/driver/_resp_driver.py src/py/vertebra/db/adapters/redis/_sync.py src/py/vertebra/db/adapters/valkey/_sync.py src/py/vertebra/db/adapters/redis/_async.py src/py/vertebra/db/adapters/valkey/_async.py && uv run --no-sync ruff format --check src/py/vertebra/db/driver/_resp_driver.py src/py/vertebra/db/adapters/redis/_sync.py src/py/vertebra/db/adapters/valkey/_sync.py src/py/vertebra/db/adapters/redis/_async.py src/py/vertebra/db/adapters/valkey/_async.py && uv run --no-sync mypy src/py/vertebra/db/driver/_resp_driver.py src/py/vertebra/db/adapters/redis/_sync.py src/py/vertebra/db/adapters/valkey/_sync.py src/py/vertebra/db/adapters/redis/_async.py src/py/vertebra/db/adapters/valkey/_async.py
```

## Acceptance Criteria

- No method body is identical between `redis/_sync.py` and `valkey/_sync.py`, or between `redis/_async.py` and `valkey/_async.py`.
- Listed tests pass unchanged.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
