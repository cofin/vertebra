---
type: Task
id: "ch03-db2:t18"
chapter_id: ch03-db2
title: "Implement PyO3 SyncDb2Pool and AsyncDb2Pool"
description: "Expose sync and async pool classes over Db2PoolCore with acquire, release, metrics, single-call methods, and Arrow helpers."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t16"
  - "ch03-db2:t17"
read_set:
  - "src/rs/vertebra-db2/src/sync_client.rs::SyncDb2Client"
  - "src/rs/vertebra-db2/src/async_client.rs::AsyncDb2Client"
files:
  - src/rs/vertebra-db2/src/sync_pool.rs
  - src/rs/vertebra-db2/src/async_pool.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 280
plan_revision: 4
plan_commit: a75234db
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
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native cursor, single runner, and connection-scoped lease rules"
tags:
  - db2
  - rust
  - pyo3
  - pooling
---

# Implement PyO3 `SyncDb2Pool` and `AsyncDb2Pool`

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/sync_pool.rs` and `src/rs/vertebra-db2/src/async_pool.rs`, adding both `pub mod` lines to `src/lib.rs`. Both wrap `Db2PoolCore` (`t10`) [^adr-006].

## Bounded Read Manifest

- `sync_client.rs::SyncDb2Client` (`t16`)
- `async_client.rs::AsyncDb2Client` (`t17`)

## Contracts & Edge Cases

- Both `SyncDb2Pool` and `AsyncDb2Pool` declare `#[pyclass(module = "vertebra._db2", frozen, immutable_type)]` (no `Py` prefix). Sync blocking methods run through hoisted `vertebra_db::py_async::run_sync_with_completion_queue`.
- `__new__(dsn=None, **kwargs)` uses `build_config_from_kwargs`; `Db2PoolCore::new` stages secrets once for the pool lifetime.
- Properties on both: `min_size`, `max_size`, `size`, `idle_size`, `borrowed_size`, `closed`.
- `SyncDb2Pool`: `acquire() -> SyncDb2Client`, `release(client)`, `close()`, `fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`, `select_to_arrow`, `stream_arrow_batches -> SyncDb2ArrowStream`, `__enter__`, `__exit__`.
- `AsyncDb2Pool`: the same methods as awaitables (`stream_arrow_batches -> Awaitable[AsyncDb2ArrowStream]`) plus `__aenter__`/`__aexit__`, on `DB2_COMPLETION_DRAINER_ATTR`.
- Pool single-call methods borrow a `PooledDb2Connection` for one runner call and return it. Pool `stream_arrow_batches` moves `Db2OwnedConn::Pooled` into `open_arrow_batch_stream` so the borrowed slot returns automatically on EOF or early stream drop.
- `acquire()` returns a client bound to `Db2OwnedConn::Pooled(PooledDb2Connection)`; `release(client)` or client `close()` returns it.
- A static `krb_token` yields `max_size == 1` (`t03`); a `token_provider` is called once per new physical connection.
- After `close()`, methods raise `InterfaceError`; borrowed clients returned later are dropped.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Static token pool | `krb_token=b"t"`, `pool_max_size=8` | `max_size == 1`. |
| Closed guard | `close()` then `fetch_value` | `InterfaceError`. |
| Metrics shape | Fresh pool | `size == 0`, `closed is False`. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib sync_pool:: --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib async_pool:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- Both pools declare `#[pyclass(module = "vertebra._db2", frozen, immutable_type)]`, share `Db2PoolCore`, and enforce the token rules from `t03`.
- Released clients and early-dropped streams return their connections cleanly without leaking pool slots.

[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native cursor, single runner, and connection-scoped lease rules.
