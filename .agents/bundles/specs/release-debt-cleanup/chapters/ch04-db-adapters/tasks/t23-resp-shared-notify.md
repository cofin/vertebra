---
type: Task
id: "ch04-db-adapters:t23"
chapter_id: ch04-db-adapters
title: "Shared RESP notify base"
description: "Move identical members of the Redis and Valkey notification sources into db/driver/_resp_notify.py and keep one channel-type guard helper."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/redis/notify.py::SyncRedisNotificationSource"
  - "src/py/vertebra/db/adapters/redis/notify.py::AsyncRedisNotificationSource"
  - "src/py/vertebra/db/adapters/valkey/notify.py::SyncValkeyNotificationSource"
  - "src/py/vertebra/db/adapters/valkey/notify.py::AsyncValkeyNotificationSource"
  - "src/py/vertebra/db/adapters/redis/notify.py::RedisNotifyConfig"
files:
  - src/py/vertebra/db/driver/_resp_notify.py
  - src/py/vertebra/db/adapters/redis/notify.py
  - src/py/vertebra/db/adapters/valkey/notify.py
tests:
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
estimated_loc: 320
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: 3e97c856
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: 3e97c856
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

# Shared RESP notify base

## Objective & Scope Boundary

Keep one copy of the notify bodies Redis and Valkey share. Class `equivalent`. `_hydrate_payload` moves with its swallow intact; `t37` owns that behavior. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- All four notification sources and both notify config structs.

## Contracts & Edge Cases

- `_resp_notify.py` holds `_SyncRESPNotificationSource` and `_AsyncRESPNotificationSource` bases plus `_hydrate_payload` and a `_require_channel_list(channels)` helper.
- `_require_channel_list` keeps the `isinstance(channels, (str, bytes))` check and its `TypeError` message; the 24 inline copies call it.
- `RedisNotifyConfig` and `ValkeyNotifyConfig` stay public in their modules.
- Engine classes keep their public names and only engine-specific members.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Channel string | `subscribe("ch")` | Same `TypeError` |
| b64 payload | `b"b64:aGk="` | `b"hi"` |
| Change feed payload | hydrated event with `data_b64` | Decoded bytes |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_redis_valkey_resp3.py src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/driver/_resp_notify.py src/py/vertebra/db/adapters/redis/notify.py src/py/vertebra/db/adapters/valkey/notify.py && uv run --no-sync ruff format --check src/py/vertebra/db/driver/_resp_notify.py src/py/vertebra/db/adapters/redis/notify.py src/py/vertebra/db/adapters/valkey/notify.py && uv run --no-sync mypy src/py/vertebra/db/driver/_resp_notify.py src/py/vertebra/db/adapters/redis/notify.py src/py/vertebra/db/adapters/valkey/notify.py
```

## Acceptance Criteria

- No method body is identical between `redis/notify.py` and `valkey/notify.py`.
- The channel-type check exists once.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
