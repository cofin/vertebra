---
type: Task
id: "ch07:t29"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Forward shared_pubsub_socket across Valkey PyO3/adapter (#477)"
description: "Expose shared_pubsub_socket on ValkeyClientConfig and _valkey.pyi, forward it from _build_valkey_client_config, and construct SyncValkeyListener/AsyncValkeyListener from Arc<RespEngine>."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch07:t28"
read_set:
  - "src/rs/vertebra-valkey/src/config.rs:32-120"
  - "src/rs/vertebra-valkey/src/client.rs:838-850"
  - "src/rs/vertebra-valkey/src/client.rs:1668-1682"
  - "src/rs/vertebra-valkey/src/pubsub.rs:62-80"
  - "src/rs/vertebra-valkey/src/pubsub.rs:202-220"
  - "src/py/vertebra/_valkey.pyi:37-95"
  - "src/py/vertebra/db/adapters/valkey/core.py:315-345"
  - "src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py:1-120"
files:
  - src/rs/vertebra-valkey/src/config.rs
  - src/rs/vertebra-valkey/src/client.rs
  - src/rs/vertebra-valkey/src/pubsub.rs
  - src/py/vertebra/_valkey.pyi
  - src/py/vertebra/db/adapters/valkey/core.py
tests:
  - src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py
estimated_loc: 130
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
  - id: resp-pubsub-rs
    resource: repo:src/rs/vertebra-resp/src/pubsub.rs::RespListenerCore
    title: "RESP pub/sub listener engine"
tags:
  - resp3
  - pubsub
  - valkey
  - pyo3
completed_at: 2026-12-16T20:51:43Z
blocked_reason: null
---

# Task ch07:t29 — Forward shared_pubsub_socket across Valkey PyO3/adapter (#477)

## Objective & Scope Boundary

Expose `shared_pubsub_socket: bool = False` on `ValkeyClientConfig` (`src/rs/vertebra-valkey/src/config.rs`) and `src/py/vertebra/_valkey.pyi`, forward it from `_build_valkey_client_config` (`src/py/vertebra/db/adapters/valkey/core.py`), and construct `SyncValkeyListener`/`AsyncValkeyListener` (`src/rs/vertebra-valkey/src/pubsub.rs`, `src/rs/vertebra-valkey/src/client.rs`) from `Arc::clone(&self.engine)` so Valkey pub/sub listeners share the `RespEngine` socket when enabled. Covers the Valkey Python/PyO3 wiring portion of GitHub issue `#477`.

## Bounded Read Manifest

- `src/rs/vertebra-valkey/src/config.rs:32-120` (`ValkeyClientConfig::new`)
- `src/rs/vertebra-valkey/src/client.rs:838-850` and `1668-1682` (`SyncValkeyClient::listener`, `AsyncValkeyClient::listener`)
- `src/rs/vertebra-valkey/src/pubsub.rs:62-80` and `202-220` (`SyncValkeyListener`, `AsyncValkeyListener`)
- `src/py/vertebra/_valkey.pyi:37-95` (`ValkeyClientConfig`)
- `src/py/vertebra/db/adapters/valkey/core.py:315-345` (`_build_valkey_client_config`)
- `src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py:1-120`

## Contracts & Edge Cases

- Add `shared_pubsub_socket: bool = false` to `ValkeyClientConfig::new` (`src/rs/vertebra-valkey/src/config.rs`) and `src/py/vertebra/_valkey.pyi`, forwarding it into `RespConfig` (and rejecting `shared_pubsub_socket=true` when `protocol_resp3=false`).
- Add `SyncValkeyListener::from_engine(engine: Arc<RespEngine>)` and `AsyncValkeyListener::from_engine(engine: Arc<RespEngine>)` in `vertebra-valkey/src/pubsub.rs` delegating to `RespListenerCore::from_engine(engine)`, and call them from `SyncValkeyClient::listener` and `AsyncValkeyClient::listener`.
- Forward `shared_pubsub_socket=config.shared_pubsub_socket` in `_build_valkey_client_config` (`src/py/vertebra/db/adapters/valkey/core.py`).

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py`:
  - `ValkeyConfig(protocol=2, shared_pubsub_socket=True)` raises `ImproperConfigurationError`.
  - Interleaved `SyncValkeyDriver`/`AsyncValkeyDriver` commands and pub/sub push frames share one accepted TCP socket (`accept_count == 1`) when `shared_pubsub_socket=True`.

## Verification

```bash
make dev-ext EXT=valkey && uv run --no-sync python -m mypy.stubtest vertebra._valkey && uv run --no-sync ruff check src/py/vertebra/db/adapters/valkey/core.py src/py/vertebra/_valkey.pyi src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py -q --tb=short
```

## Acceptance Criteria

- Issue `#477` Valkey Python/PyO3 `shared_pubsub_socket` forwarding and `stubtest` pass end-to-end.
