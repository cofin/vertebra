---
type: Task
id: "ch04-db-adapters:t38"
chapter_id: ch04-db-adapters
title: "Remove redis_hash_slot and valkey_hash_slot aliases"
description: "Delete the RedisCore/ValkeyCore hash-slot alias methods and their module-level exports, which have no callers."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch04-db-adapters:t37"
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
  - CHANGELOG.md
tests:
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
estimated_loc: 40
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: 1bb519ad
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: 1bb519ad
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

Delete hash-slot aliases that duplicate `hash_slot` in the Redis and Valkey adapter packages under approved PA-32. Class `behavior_change`, public. Native companion extensions (`_redis.pyi`, `_valkey.pyi`, Rust crates) and `db/driver/_resp.py` keep their low-level native names untouched. [^scout-db-adapters] [^chapter-spec] [^root-spec]

## Bounded Read Manifest

- Alias methods and module-level assignments in both core modules.
- `__all__` and lazy-export maps in both package `__init__.py` files.

## Contracts & Edge Cases

- Delete `RedisCore.redis_hash_slot`, `ValkeyCore.redis_hash_slot`, `ValkeyCore.valkey_hash_slot`, and the matching module-level names and `__all__` entries in `db/adapters/{redis,valkey}`.
- `hash_slot` stays. Native companion stubs (`_redis.pyi`, `_valkey.pyi`), Rust crates, and `db/driver/_resp.py` keep `redis_hash_slot`/`valkey_hash_slot`.
- Prove zero adapter/doc callers with `git grep -n -F -e 'redis_hash_slot' -e 'valkey_hash_slot' -- src/py/vertebra/db/adapters docs/`.
- Add one `CHANGELOG.md` entry under the unreleased heading for PA-32, in the same commit.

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

- `git grep -n -F -e 'redis_hash_slot' -e 'valkey_hash_slot' -- src/py/vertebra/db/adapters docs/` returns nothing outside `CHANGELOG.md`.
- `CHANGELOG.md` records PA-32.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register and Classification Contract.
