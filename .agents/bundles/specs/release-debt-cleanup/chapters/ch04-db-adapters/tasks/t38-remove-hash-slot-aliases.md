---
type: Task
id: "ch04-db-adapters:t38"
chapter_id: ch04-db-adapters
title: "Remove redis_hash_slot and valkey_hash_slot aliases"
description: "Delete the RedisCore/ValkeyCore hash-slot alias methods and their module-level exports, which have no callers."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch04-db-adapters:t32"
read_set:
  - "src/py/vertebra/db/adapters/redis/core.py::RedisCore.redis_hash_slot"
  - "src/py/vertebra/db/adapters/valkey/core.py::ValkeyCore.redis_hash_slot"
  - "src/py/vertebra/db/adapters/valkey/core.py::ValkeyCore.valkey_hash_slot"
  - src/py/vertebra/db/adapters/redis/__init__.py
  - src/py/vertebra/db/adapters/valkey/__init__.py
files:
  - src/py/vertebra/db/adapters/redis/core.py
  - src/py/vertebra/db/adapters/valkey/core.py
  - src/py/vertebra/db/adapters/redis/__init__.py
  - src/py/vertebra/db/adapters/valkey/__init__.py
tests:
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
estimated_loc: 40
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
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register and Classification Contract"
tags:
  - adapters
  - redis
  - valkey
  - public-surface
---

# Remove `redis_hash_slot` and `valkey_hash_slot` aliases

## Objective & Scope Boundary

Delete hash-slot aliases that duplicate `hash_slot`. They are in package `__all__`, so the change is public and waits for PA-32. Class `behavior_change`, public. [^scout-db-adapters] [^chapter-spec] [^root-spec]

## Bounded Read Manifest

- Alias methods and module-level assignments in both core modules.
- `__all__` and lazy-export maps in both package `__init__.py` files.

## Contracts & Edge Cases

- Delete `RedisCore.redis_hash_slot`, `ValkeyCore.redis_hash_slot`, `ValkeyCore.valkey_hash_slot`, and the matching module-level names and `__all__` entries.
- `hash_slot` stays.
- Prove zero callers with `git grep -n -F 'redis_hash_slot'` and `'valkey_hash_slot'` across `src/` and `docs/`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| hash_slot | `hash_slot("{user}1")` | Same slot |
| Removed export | `from vertebra.db.adapters.redis import redis_hash_slot` | `ImportError` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_redis_valkey_driver.py src/py/tests/unit/db/test_redis_valkey_resp3.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/redis src/py/vertebra/db/adapters/valkey && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/redis src/py/vertebra/db/adapters/valkey && uv run --no-sync mypy src/py/vertebra/db/adapters/redis src/py/vertebra/db/adapters/valkey
```

## Acceptance Criteria

- Neither alias appears in `src/` or `docs/` outside `CHANGELOG.md`.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register and Classification Contract.
