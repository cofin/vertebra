---
type: Task
id: "ch04:t09"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Migrate Oracle pure-blocking async hand-offs to 2-hop helper"
description: "Migrate AsyncOracleClient::enqueue_notification in vertebra-oracle/src/client/py.rs and pure-blocking pool methods in pool.rs from 4-hop async wrappers to 2-hop spawn_blocking_completion."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch04:t06"
  - "ch04:t03"
read_set:
  - "src/rs/vertebra-oracle/src/client/py.rs:1158-1193"
  - "src/rs/vertebra-oracle/src/pool.rs:460-485"
  - "src/rs/vertebra-oracle/src/pool.rs:1230-1255"
  - "src/rs/vertebra-oracle/src/pool.rs:1330-1405"
  - "src/py/tests/unit/db/adapters/oracle/test_core.py:1-120"
  - "src/py/tests/unit/db/adapters/oracle/test_notify.py:1-120"
files:
  - src/rs/vertebra-oracle/src/client/py.rs
  - src/rs/vertebra-oracle/src/pool.rs
tests:
  - src/py/tests/unit/db/adapters/oracle/test_core.py
  - src/py/tests/unit/db/adapters/oracle/test_notify.py
estimated_loc: 110
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: oracle-client
    resource: "repo:src/rs/vertebra-oracle/src/client/py.rs::enqueue_notification"
    title: "Oracle async blocking bridge"
  - id: oracle-pool
    resource: "repo:src/rs/vertebra-oracle/src/pool.rs::AsyncOraclePool"
    title: "Oracle async pool blocking methods"
tags:
  - oracle
  - async-bridge
  - performance
---

# ch04:t09 — Migrate Oracle Pure-Blocking Async Hand-Offs to 2-Hop Helper

## Objective & Scope Boundary

Migrate `AsyncOracleClient::enqueue_notification` in `src/rs/vertebra-oracle/src/client/py.rs` and the pure-blocking `AsyncOraclePool` methods (`release`, `evict`, `close`) in `src/rs/vertebra-oracle/src/pool.rs` from 4-hop `spawn_rust_db_task_with_attr` + `spawn_blocking` to 2-hop `spawn_blocking_completion`, and execute the serialized `make dev-ext EXT=oracle` rebuild checkpoint[^oracle-client][^oracle-pool]. Leave genuinely async pool checkout workflows (`acquire_async` + `dispatch_async_raw` in `src/rs/vertebra-oracle/src/pool.rs:468` and `src/rs/vertebra-oracle/src/pool.rs:1237`) on `spawn_rust_db_task_with_attr`.

## Bounded Read Manifest

- `src/rs/vertebra-oracle/src/client/py.rs:1158-1193` — `AsyncOracleClient::enqueue_notification` blocking hand-off.
- `src/rs/vertebra-oracle/src/pool.rs:460-485` — async pool checkout path (confirm stays async).
- `src/rs/vertebra-oracle/src/pool.rs:1230-1255` — `dispatch_async_raw` (confirm stays async).
- `src/rs/vertebra-oracle/src/pool.rs:1330-1405` — `release`, `evict`, `close`.
- `src/py/tests/unit/db/adapters/oracle/test_core.py:1-120` — Oracle core async unit tests.
- `src/py/tests/unit/db/adapters/oracle/test_notify.py:1-120` — Oracle notification enqueue tests.

## Contracts & Edge Cases

- Rewrite `AsyncOracleClient::enqueue_notification` in `client/py.rs` to delegate directly to `vertebra_db::py_async::spawn_blocking_completion(py, work, |py, msg_id| Ok(PyBytes::new(py, &msg_id).into_any().unbind()), |py, err| err.to_py_err(py), ORACLE_COMPLETION_DRAINER_ATTR)` returning `PyResult<TaskAwaitable>`.
- Rewrite `release`, `evict`, and `close` in `pool.rs` to call `spawn_blocking_completion(py, work, |py, ()| Ok(py.None()), |py, err| err.to_py_err(py), ORACLE_COMPLETION_DRAINER_ATTR)` directly returning `PyResult<TaskAwaitable>`.
- Keep `acquire_async` and `dispatch_async_raw` on `spawn_rust_db_task_with_attr` because they await Tokio async permits before performing blocking work.
- Edge cases: Preserve Oracle error code mapping (`ORA-*` -> Python exception classes) and clean pool shutdown when `close()` runs while notifications are pending.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Oracle Rust unit tests | `src/rs/vertebra-oracle` | All Rust unit tests pass without regressions. |
| Oracle core and notify unit tests | `test_core.py`, `test_notify.py` | Async blocking calls and notification enqueue/close paths resolve and propagate errors identically. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-oracle --locked -q
make dev-ext EXT=oracle
uv run --no-sync python -m mypy.stubtest vertebra._oracle
uv run --no-sync pytest src/py/tests/unit/db/adapters/oracle/test_core.py src/py/tests/unit/db/adapters/oracle/test_notify.py -q --tb=short
```

## Acceptance Criteria

- [ ] `AsyncOracleClient::enqueue_notification` and pure-blocking `pool.rs` operations (`release`, `evict`, `close`) use 2-hop `spawn_blocking_completion` returning `PyResult<TaskAwaitable>`.
- [ ] Async permit checkout workflows (`acquire_async`, `dispatch_async_raw`) remain intact on `spawn_rust_db_task_with_attr`.
- [ ] `make dev-ext EXT=oracle`, `cargo test -p vertebra-oracle`, `mypy.stubtest vertebra._oracle`, and Oracle unit suites pass.
