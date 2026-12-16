---
type: Task
id: "ch07:t28"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Forward shared_pubsub_socket across BaseRESPConfig and Redis PyO3/adapter (#477)"
description: "Expose shared_pubsub_socket on BaseRESPConfig and forward it through build_redis_client_kwargs, SyncRedisClient/AsyncRedisClient, SyncRedisListener/AsyncRedisListener, and _redis.pyi."
worksheet_format: compact
status: draft
state: pending
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch07:t25"
  - "ch07:t27"
read_set:
  - "src/py/vertebra/db/driver/resp.py:165-196"
  - "src/py/vertebra/db/driver/resp.py:309-352"
  - "src/rs/vertebra-redis/src/py_client.rs:43-95"
  - "src/rs/vertebra-redis/src/py_client.rs:265-330"
  - "src/rs/vertebra-redis/src/py_client.rs:475-490"
  - "src/rs/vertebra-redis/src/py_client.rs:768-835"
  - "src/rs/vertebra-redis/src/py_client.rs:998-1012"
  - "src/rs/vertebra-redis/src/pubsub.rs:65-85"
  - "src/rs/vertebra-redis/src/pubsub.rs:160-180"
  - "src/py/vertebra/_redis.pyi:80-130"
  - "src/py/vertebra/_redis.pyi:191-245"
  - "src/py/vertebra/db/adapters/redis/core.py:67-96"
  - "src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py:1-120"
files:
  - src/py/vertebra/db/driver/resp.py
  - src/rs/vertebra-redis/src/py_client.rs
  - src/rs/vertebra-redis/src/pubsub.rs
  - src/py/vertebra/_redis.pyi
  - src/py/vertebra/db/adapters/redis/core.py
tests:
  - src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py
estimated_loc: 140
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: resp-driver-py
    resource: repo:src/py/vertebra/db/driver/resp.py::BaseRESPConfig
    title: "Shared BaseRESPConfig for Redis and Valkey"
  - id: resp-pubsub-rs
    resource: repo:src/rs/vertebra-resp/src/pubsub.rs::RespListenerCore
    title: "RESP pub/sub listener engine"
tags:
  - resp3
  - pubsub
  - redis
  - pyo3
---

# Task ch07:t28 — Forward shared_pubsub_socket across BaseRESPConfig and Redis PyO3/adapter (#477)

## Objective & Scope Boundary

Expose `shared_pubsub_socket: bool = False` on `BaseRESPConfig` (`src/py/vertebra/db/driver/resp.py`)[^resp-driver-py], forward it through `build_redis_client_kwargs` (`src/py/vertebra/db/adapters/redis/core.py`), `SyncRedisClient`/`AsyncRedisClient` (`src/rs/vertebra-redis/src/py_client.rs`), and `src/py/vertebra/_redis.pyi`, and construct `SyncRedisListener`/`AsyncRedisListener` (`src/rs/vertebra-redis/src/pubsub.rs`) from `Arc::clone(&self.engine)` so Redis pub/sub listeners share the `RespEngine` socket when enabled. Covers the Python base config and Redis wiring portion of GitHub issue `#477`.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/resp.py:165-196` and `309-352` (`BaseRESPConfig`, `pool_key`)
- `src/rs/vertebra-redis/src/py_client.rs:43-95`, `265-330`, `475-490`, `768-835`, and `998-1012` (`build_engine_from_args`, `SyncRedisClient`, `AsyncRedisClient`, `create_listener`)
- `src/rs/vertebra-redis/src/pubsub.rs:65-85` and `160-180` (`SyncRedisListener`, `AsyncRedisListener`)
- `src/py/vertebra/_redis.pyi:80-130` and `191-245`
- `src/py/vertebra/db/adapters/redis/core.py:67-96` (`build_redis_client_kwargs`)
- `src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py:1-120`

## Contracts & Edge Cases

- Add `shared_pubsub_socket: bool = False` to `BaseRESPConfig` (`resp.py`), raising `ImproperConfigurationError` if `shared_pubsub_socket=True` with `protocol != 3`, and include `self.shared_pubsub_socket` in `pool_key()` when `True`.
- Add `shared_pubsub_socket: bool = false` to `SyncRedisClient::new`, `AsyncRedisClient::new`, `build_engine_from_args` (`py_client.rs`), and `src/py/vertebra/_redis.pyi`, forwarding it into `RespConfig::build_redis`.
- Add `SyncRedisListener::from_engine(engine: Arc<RespEngine>)` and `AsyncRedisListener::from_engine(engine: Arc<RespEngine>)` in `vertebra-redis/src/pubsub.rs` delegating to `RespListenerCore::from_engine(engine)`, and call them from `SyncRedisClient::create_listener` and `AsyncRedisClient::create_listener`.
- Forward `"shared_pubsub_socket": config.shared_pubsub_socket` in `build_redis_client_kwargs` (`src/py/vertebra/db/adapters/redis/core.py`).

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py`:
  - `RedisConfig(protocol=2, shared_pubsub_socket=True)` raises `ImproperConfigurationError`.
  - Interleaved `SyncRedisDriver`/`AsyncRedisDriver` commands and pub/sub push frames share one accepted TCP socket (`accept_count == 1`) when `shared_pubsub_socket=True`.

## Verification

```bash
make dev-ext EXT=redis && uv run --no-sync python -m mypy.stubtest vertebra._redis && uv run --no-sync ruff check src/py/vertebra/db/driver/resp.py src/py/vertebra/db/adapters/redis/core.py src/py/vertebra/_redis.pyi src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py -q --tb=short
```

## Acceptance Criteria

- Issue `#477` `BaseRESPConfig` and Redis Python/PyO3 `shared_pubsub_socket` forwarding and `stubtest` pass.
