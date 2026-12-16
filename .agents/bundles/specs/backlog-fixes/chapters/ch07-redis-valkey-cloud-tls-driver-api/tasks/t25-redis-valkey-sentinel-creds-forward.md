---
type: Task
id: "ch07:t25"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Forward sentinel_username and sentinel_password from Redis and Valkey configs (#476)"
description: "Pass sentinel_username and sentinel_password through build_redis_client_kwargs and _build_valkey_client_config."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch07:t24"
read_set:
  - "src/py/vertebra/db/adapters/redis/core.py:67-96"
  - "src/py/vertebra/db/adapters/valkey/core.py:315-345"
  - "src/py/tests/unit/db/adapters/redis_valkey/test_driver.py:1-150"
files:
  - src/py/vertebra/db/adapters/redis/core.py
  - src/py/vertebra/db/adapters/valkey/core.py
tests:
  - src/py/tests/unit/db/adapters/redis_valkey/test_driver.py
estimated_loc: 80
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: resp-driver-py
    resource: repo:src/py/vertebra/db/driver/resp.py::BaseRESPConfig
    title: "Shared BaseRESPConfig Sentinel properties"
tags:
  - redis
  - valkey
  - sentinel
completed_at: 2026-12-16T20:30:13Z
blocked_reason: null
---

# Task ch07:t25 — Forward sentinel_username and sentinel_password from Redis and Valkey configs (#476)

## Objective & Scope Boundary

Forward `config.sentinel_username` and `config.sentinel_password` from `build_redis_client_kwargs` (`src/py/vertebra/db/adapters/redis/core.py`) and `_build_valkey_client_config` (`src/py/vertebra/db/adapters/valkey/core.py`) into the native Redis and Valkey clients. Covers the Python adapter wiring portion of GitHub issue `#476`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/redis/core.py:67-96` (`build_redis_client_kwargs`)
- `src/py/vertebra/db/adapters/valkey/core.py:315-345` (`_build_valkey_client_config`)
- `src/py/tests/unit/db/adapters/redis_valkey/test_driver.py:1-150`

## Contracts & Edge Cases

- Include `"sentinel_username": config.sentinel_username` and `"sentinel_password": config.sentinel_password` in `build_redis_client_kwargs`.
- Pass `sentinel_username=config.sentinel_username` and `sentinel_password=config.sentinel_password` to `mod.ValkeyClientConfig(...)` in `_build_valkey_client_config`.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/redis_valkey/test_driver.py` with `@pytest.mark.parametrize("dialect", ["redis", "valkey"])` tests verifying `SyncRedisDriver`/`AsyncRedisDriver` and `SyncValkeyDriver`/`AsyncValkeyDriver` pass Sentinel credentials end-to-end into native Sentinel handshakes.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/redis/core.py src/py/vertebra/db/adapters/valkey/core.py src/py/tests/unit/db/adapters/redis_valkey/test_driver.py && uv run --no-sync mypy src/py/vertebra/db/adapters/redis/core.py src/py/vertebra/db/adapters/valkey/core.py src/py/tests/unit/db/adapters/redis_valkey/test_driver.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/redis_valkey/test_driver.py -q --tb=short
```

## Acceptance Criteria

- Issue `#476` criteria pass end-to-end across both Redis and Valkey Python drivers.
