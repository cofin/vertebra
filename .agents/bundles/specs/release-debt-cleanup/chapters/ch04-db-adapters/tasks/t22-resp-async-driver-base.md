---
type: Task
id: "ch04-db-adapters:t22"
chapter_id: ch04-db-adapters
title: "Shared RESP async driver bodies"
description: "Add _AsyncRESPDriverBase to db/adapters/_resp_driver.py and move identical members of AsyncRedisDriver and AsyncValkeyDriver into it."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch04-db-adapters:t21"
read_set:
  - src/py/vertebra/db/adapters/_resp_driver.py
  - "src/py/vertebra/db/adapters/redis/_async.py::AsyncRedisDriver"
  - "src/py/vertebra/db/adapters/valkey/_async.py::AsyncValkeyDriver"
  - "src/py/vertebra/db/adapters/valkey/_async.py::_AsyncValkeySubscriptionStream"
files:
  - src/py/vertebra/db/adapters/_resp_driver.py
  - src/py/vertebra/db/adapters/redis/_async.py
  - src/py/vertebra/db/adapters/valkey/_async.py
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

# Shared RESP async driver bodies

## Objective & Scope Boundary

Finish the RESP driver merge for async drivers. Class `equivalent`. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- Both async RESP drivers and `_AsyncValkeySubscriptionStream`.

## Contracts & Edge Cases

- `class _AsyncRESPDriverBase[ConfigT: BaseRESPConfig](_RESPDriverBase[ConfigT])` holds async bodies identical between the two engines.
- Move remaining no-I/O members identical across modes into `_RESPDriverBase`.
- `_AsyncValkeySubscriptionStream` stays in `valkey/_async.py` unless Redis has an identical class.
- Private `_ensure_token_async` and `_apply_token_async` names keep their suffix here; `t32` renames them.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Async scan | fake async client | Same keys on both |
| Subscription stream | Valkey pub/sub | Same messages |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_redis_valkey_driver.py src/py/tests/unit/db/test_redis_valkey_resp3.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/_resp_driver.py src/py/vertebra/db/adapters/redis/_async.py src/py/vertebra/db/adapters/valkey/_async.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/_resp_driver.py src/py/vertebra/db/adapters/redis/_async.py src/py/vertebra/db/adapters/valkey/_async.py && uv run --no-sync mypy src/py/vertebra/db/adapters/_resp_driver.py src/py/vertebra/db/adapters/redis/_async.py src/py/vertebra/db/adapters/valkey/_async.py
```

## Acceptance Criteria

- No method body is identical between `redis/_async.py` and `valkey/_async.py`.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
