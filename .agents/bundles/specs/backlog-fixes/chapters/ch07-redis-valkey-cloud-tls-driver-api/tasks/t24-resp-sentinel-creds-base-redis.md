---
type: Task
id: "ch07:t24"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Expose sentinel_username and sentinel_password in BaseRESPConfig and _redis (#476)"
description: "Add sentinel_username and sentinel_password fields on BaseRESPConfig and wire them through SyncRedisClient, AsyncRedisClient, and _redis.pyi."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch07:t23"
read_set:
  - "src/py/vertebra/db/driver/resp.py:165-196"
  - "src/py/vertebra/db/driver/resp.py:309-352"
  - "src/rs/vertebra-redis/src/py_client.rs:43-93"
  - "src/rs/vertebra-redis/src/py_client.rs:265-330"
  - "src/rs/vertebra-redis/src/py_client.rs:768-835"
  - "src/py/vertebra/_redis.pyi:80-130"
  - "src/py/vertebra/_redis.pyi:191-245"
files:
  - src/py/vertebra/db/driver/resp.py
  - src/rs/vertebra-redis/src/py_client.rs
  - src/py/vertebra/_redis.pyi
tests:
  - src/py/tests/unit/db/adapters/redis_valkey/test_driver.py
estimated_loc: 110
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: resp-driver-py
    resource: repo:src/py/vertebra/db/driver/resp.py::BaseRESPConfig
    title: "Shared BaseRESPConfig for Redis and Valkey"
tags:
  - redis
  - sentinel
  - pyo3
completed_at: 2026-12-16T20:25:44Z
blocked_reason: null
---

# Task ch07:t24 — Expose sentinel_username and sentinel_password in BaseRESPConfig and _redis (#476)

## Objective & Scope Boundary

Add `sentinel_username` and `sentinel_password` to `BaseRESPConfig` (`src/py/vertebra/db/driver/resp.py`)[^resp-driver-py], accept and forward both on `SyncRedisClient` and `AsyncRedisClient` in `src/rs/vertebra-redis/src/py_client.rs`, and update `src/py/vertebra/_redis.pyi`. Covers the base config and Redis native PyO3 portion of GitHub issue `#476`.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/resp.py:165-196` and `309-352` (`BaseRESPConfig`, `pool_key`)
- `src/rs/vertebra-redis/src/py_client.rs:43-93`, `265-330`, and `768-835` (`build_engine_from_args`, `SyncRedisClient::new`, `AsyncRedisClient::new`)
- `src/py/vertebra/_redis.pyi:80-130` and `191-245`

## Contracts & Edge Cases

- Add `sentinel_username: str | None = None` and `sentinel_password: str | None = None` to `BaseRESPConfig`, including `self.sentinel_username or ""` (and whether password is set) in `pool_key()` when Sentinel options are non-default while never leaking `sentinel_password` in `__repr__`.
- Reject non-empty `sentinel_username` without `sentinel_password`? Only if Sentinel requires password alongside ACL username (follow Rust `src/rs/vertebra-resp/src/pubsub.rs:140` / `src/rs/vertebra-resp/src/sentinel.rs` behavior: allow `sentinel_password` alone for legacy `AUTH <pass>` and `sentinel_username` + `sentinel_password` for ACL `AUTH <user> <pass>`; raise `ImproperConfigurationError` if `sentinel_username` is set without `sentinel_password`).
- Add `sentinel_username: Option<String> = None` and `sentinel_password: Option<String> = None` to `SyncRedisClient::new`, `AsyncRedisClient::new`, `build_engine_from_args`, and `src/py/vertebra/_redis.pyi`, forwarding both into `RespConfig::build_redis`.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/redis_valkey/test_driver.py` with `@pytest.mark.parametrize`:
  - `RedisConfig` and `ValkeyConfig` accept `sentinel_username` and `sentinel_password`, reject `sentinel_username` without `sentinel_password`, and redact `sentinel_password` in `repr()`.
  - `SyncRedisClient` and `AsyncRedisClient` authenticate against a local Sentinel socket using forwarded credentials.

## Verification

```bash
make dev-ext EXT=redis && uv run --no-sync python -m mypy.stubtest vertebra._redis && uv run --no-sync ruff check src/py/vertebra/db/driver/resp.py src/py/vertebra/_redis.pyi src/py/tests/unit/db/adapters/redis_valkey/test_driver.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/redis_valkey/test_driver.py -q --tb=short
```

## Acceptance Criteria

- Issue `#476` `BaseRESPConfig` and `vertebra._redis` Sentinel credential fields and `stubtest` pass.
