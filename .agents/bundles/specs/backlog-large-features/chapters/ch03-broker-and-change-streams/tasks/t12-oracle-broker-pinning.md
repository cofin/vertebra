---
type: Task
id: "ch03:t12"
chapter_id: ch03-broker-and-change-streams
title: "Implement per-lease pinned transactions in OracleBrokerBackend (#417)"
description: "Pin checked-out OracleWorkerHandle sessions per (pool_id, lease_slot) in OracleBrokerBackend across Begin, Execute, Savepoint, Rollback, and Commit with generation fencing."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-oracle/src/lib.rs:207-385"
  - "src/rs/vertebra-oracle/src/pool.rs:381-440"
  - "src/rs/vertebra-oracle/src/pool.rs:504-565"
  - "src/rs/vertebra-postgres/src/lib.rs:236-286"
  - "src/rs/vertebra-postgres/tests/broker_pinning_tests.rs:380-545"
files:
  - src/rs/vertebra-oracle/src/lib.rs
tests:
  - src/rs/vertebra-oracle/tests/broker_pinning_tests.rs
estimated_loc: 220
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: deeff846a
sources:
  - id: oracle-broker
    resource: "repo:src/rs/vertebra-oracle/src/lib.rs::OracleBrokerBackend"
    title: "Oracle broker backend and capsule entrypoint"
  - id: oracle-pool
    resource: "repo:src/rs/vertebra-oracle/src/pool.rs::OraclePoolCore"
    title: "Oracle connection pool checkout and release"
tags:
  - oracle
  - broker
  - transactions
  - issue-417
completed_at: 2026-12-17T17:35:27Z
blocked_reason: null
---

# Task ch03:t12 — Implement per-lease pinned transactions in OracleBrokerBackend (#417)

## Objective & Scope Boundary

Add per-`(pool_id, lease_slot)` pinned `OracleWorkerHandle` transactions with `lease_generation` fencing to `OracleBrokerBackend` [^oracle-broker] over `OraclePoolCore` [^oracle-pool] for GitHub issue `#417`.

## Bounded Read Manifest

- `src/rs/vertebra-oracle/src/lib.rs:207-385` (`OracleBrokerBackend`, `BrokerPoolBackend` impl)
- `src/rs/vertebra-oracle/src/pool.rs:381-440` (`OraclePoolCore::acquire_sync`)
- `src/rs/vertebra-oracle/src/pool.rs:504-565` (`OraclePoolCore::release_sync`)
- `src/rs/vertebra-postgres/src/lib.rs:236-286` (`PinnedSlotState` reference layout)
- `src/rs/vertebra-postgres/tests/broker_pinning_tests.rs:380-545` (lifecycle and fencing contract)

## Symbol & Signature Contracts

1. **`src/rs/vertebra-oracle/src/lib.rs`**:
   - Add `pinned: StdMutex<HashMap<(u64, u32), PinnedSlotState>>` on `OracleBrokerBackend` where each active entry stores `(lease_generation, Arc<OraclePoolCore>, Arc<OracleWorkerHandle>)` behind `Arc<StdMutex<Option<...>>>`.
   - **`DbRpcOp::Begin`**: Reject `lease_generation == 0`, acquire a dedicated worker via `pool.acquire_sync(OracleCheckoutRequest::default())`, dispatch `WorkerCommand::Begin` (releasing with `discard=true` if `Begin` fails), and install under `(pool_id, lease_slot)` (rolling back and releasing any superseded prior entry).
   - **`DbRpcOp::Execute`**: When `lease_generation > 0`, inspect `(pool_id, lease_slot)`: reject `lease_generation < high_water_gen` with stale-generation error; if active and matching generation, dispatch `WorkerCommand::Query`/`Execute` on the pinned `OracleWorkerHandle` without calling `pool.release_sync`; if unleased (`0, 0`) or no active pin, acquire a separate worker, run, and `pool.release_sync` immediately.
   - **`DbRpcOp::Savepoint` & `DbRpcOp::Rollback(Some(sp))`**: Run `WorkerCommand::Savepoint` / `RollbackToSavepoint` on the pinned `OracleWorkerHandle`; fail cleanly when idle.
   - **`DbRpcOp::Commit` & `DbRpcOp::Rollback(None)`**: Take the pinned `OracleWorkerHandle`, dispatch `WorkerCommand::Commit` / `WorkerCommand::Rollback`, and call `pool.release_sync(&worker, None, discard)` (idle `Rollback(None)` succeeds idempotently; idle `Commit` errors cleanly).
   - **`DbRpcOp::Cancel`**: If a pinned worker exists for `(pool_id, lease_slot)` matching generation, call `worker.break_handle().break_execution()` on that worker directly.
   - **`close_pool(pool_id)`**: Drain all `pinned` entries for `pool_id` (dispatch `WorkerCommand::Rollback` and `release_sync(..., discard=true)`) before `pool.close_sync()`.

## Edge Cases & Error Semantics

- **Fencing & Concurrency**: Ensure `OracleBrokerBackend` enforces the exact generation-fencing rules (`stale lease generation` on older generation, eviction on higher generation, and immediate release if `close_pool` races with `Begin`).
- **Offline Testing**: Because `OracleWorkerHandle` connects to an Oracle database, verify generation fencing, idle error contracts, stale eviction, and `OraclePoolCore` integration via unit tests in `broker_pinning_tests.rs`. Run the live Oracle check only when `VERTEBRA_CONFORMANCE_ORACLE_DSN` is opted in.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-oracle/tests/broker_pinning_tests.rs`**:
  - Verify `Begin` with `gen=0` rejection, idle `Commit`/`Savepoint`/`Rollback(sp)` errors, idle `Rollback(None)` success, and slot/generation fencing state transitions across `OracleBrokerBackend` (plus an env-gated live Oracle test for interleaved multi-worker `pool_size > 1` transactions when `VERTEBRA_CONFORMANCE_ORACLE_DSN` is set).

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-oracle --test broker_pinning_tests
```

## Acceptance Criteria

- `OracleBrokerBackend` pins `OracleWorkerHandle` per `(pool_id, lease_slot)` across transaction operations and rolls back/releases on commit, rollback, expiry, and `close_pool`.
- `broker_pinning_tests` passes with zero errors.

## Notes & Discoveries

- Keeping `OracleWorkerHandle` checked out until `Commit`/`Rollback` preserves Oracle session transaction state across interleaved DBRPC requests without altering `OraclePoolCore`.
- Stored `(lease_generation, Arc<OracleBreakHandle>)` on `PinnedSlotState` alongside `PinnedOracleConn` (`Arc<StdMutex<Option<(u64, Arc<OraclePoolCore>, Arc<OracleWorkerHandle>)>>>`) so `DbRpcOp::Cancel` invokes `break_handle().break_execution()` without blocking behind an in-flight `Execute` lock on `PinnedOracleConn`.
- `oracle_broker_live_multi_worker_pinning` in `src/rs/vertebra-oracle/tests/broker_pinning_tests.rs` requires `VERTEBRA_CONFORMANCE_ORACLE_DSN`; offline runs verify `Begin(gen=0)` rejection, idle `Commit`/`Savepoint`/`Rollback` contracts, generation fencing, `OracleWorkerHandle` + `OraclePoolCore` unit tests, `Cancel`, eviction, and `close_pool` draining, while live multi-worker Oracle server execution remains unverified offline.
- Workspace-wide `make lint` was not run because sibling parallel tasks (`ch03:t10`, `ch03:t11`) share the workspace; targeted `cargo fmt -p vertebra-oracle -- --check` and `cargo clippy -p vertebra-oracle --all-targets -- -D warnings` passed instead.
