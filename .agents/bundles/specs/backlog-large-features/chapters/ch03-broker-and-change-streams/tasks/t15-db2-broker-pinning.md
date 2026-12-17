---
type: Task
id: "ch03:t15"
chapter_id: ch03-broker-and-change-streams
title: "Implement per-lease pinned transactions in Db2BrokerBackend (#417)"
description: "Pin PooledDb2Connection instances per (pool_id, lease_slot) in Db2BrokerBackend across Begin, Execute, Savepoint, Rollback, and Commit with generation fencing."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-db2/src/broker.rs:215-360"
  - "src/rs/vertebra-db2/src/pool.rs:201-250"
  - "src/rs/vertebra-db2/src/connection.rs:190-275"
  - "src/rs/vertebra-postgres/src/lib.rs:236-286"
  - "src/rs/vertebra-postgres/tests/broker_pinning_tests.rs:380-545"
files:
  - src/rs/vertebra-db2/src/broker.rs
tests:
  - src/rs/vertebra-db2/tests/broker_pinning_tests.rs
estimated_loc: 220
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: deeff846a
sources:
  - id: db2-broker
    resource: "repo:src/rs/vertebra-db2/src/broker.rs::Db2BrokerBackend"
    title: "Db2 broker backend"
  - id: db2-pool
    resource: "repo:src/rs/vertebra-db2/src/pool.rs::Db2PoolCore"
    title: "Db2 connection pool"
tags:
  - db2
  - broker
  - transactions
  - issue-417
completed_at: 2026-12-17T17:49:07Z
blocked_reason: null
---

# Task ch03:t15 — Implement per-lease pinned transactions in Db2BrokerBackend (#417)

## Objective & Scope Boundary

Add per-`(pool_id, lease_slot)` pinned `PooledDb2Connection` transactions with `lease_generation` fencing to `Db2BrokerBackend` [^db2-broker] over `Db2PoolCore` [^db2-pool] for GitHub issue `#417`.

## Bounded Read Manifest

- `src/rs/vertebra-db2/src/broker.rs:215-360` (`Db2BrokerBackend` `BrokerPoolBackend` impl)
- `src/rs/vertebra-db2/src/pool.rs:201-250` (`Db2PoolCore::acquire`)
- `src/rs/vertebra-db2/src/connection.rs:190-275` (`Db2Connection::begin`, `commit`, `rollback`, `savepoint`, `rollback_to_savepoint`)
- `src/rs/vertebra-postgres/src/lib.rs:236-286` (`PinnedSlotState` reference layout)
- `src/rs/vertebra-postgres/tests/broker_pinning_tests.rs:380-545` (lifecycle and fencing contract)

## Symbol & Signature Contracts

1. **`src/rs/vertebra-db2/src/broker.rs`**:
   - Add `pinned: Arc<StdMutex<HashMap<(u64, u32), PinnedSlotState>>>` on `Db2BrokerBackend` holding `(lease_generation, PooledDb2Connection)` wrapped in `Arc<tokio::sync::Mutex<Option<...>>>` so `#[derive(Clone)]` on `Db2BrokerBackend` remains valid and clones share pinned transaction state.
   - **`DbRpcOp::Begin`**: Reject `lease_generation == 0`, acquire `conn = pool.acquire().await?`, call `conn.begin(None).await` (returning/discarding on error), and install under `(pool_id, lease_slot)` (rolling back and returning any superseded entry).
   - **`DbRpcOp::Execute`**: When `lease_generation > 0`, inspect `(pool_id, lease_slot)`: reject `lease_generation < high_water_gen` with stale-generation error; if active and matching generation, execute `Db2StatementRunner::run_statement(&mut conn, &raw_sql, &params, false)` on the pinned `PooledDb2Connection`; if unleased (`0, 0`) or no active pin, acquire and return a separate `PooledDb2Connection`.
   - **`DbRpcOp::Savepoint` & `DbRpcOp::Rollback(Some(sp))`**: Run `conn.savepoint(&sp).await` / `conn.rollback_to_savepoint(&sp).await` on the matching pinned `PooledDb2Connection`; fail cleanly when idle.
   - **`DbRpcOp::Commit` & `DbRpcOp::Rollback(None)`**: Take the pinned `PooledDb2Connection`, run `conn.commit().await` / `conn.rollback().await`, and call `conn.return_to_pool().await` (idle `Rollback(None)` succeeds idempotently; idle `Commit` errors).
   - **`close_pool(pool_id)`**: Drain all `pinned` entries for `pool_id` (`conn.rollback().await` + `conn.return_to_pool().await`) before removing `Db2PoolCore`.

## Edge Cases & Error Semantics

- **DRDA Connection Return**: Ensure pinned `PooledDb2Connection` always calls `conn.return_to_pool().await` (never silently dropping a connection still marked `borrowed` without returning/closing its pool accounting).
- **Offline Testing**: Verify generation fencing, idle error contracts, and DRDA loopback wire replay (when available in `vertebra-db2/tests/`) without requiring a live Db2 server.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-db2/tests/broker_pinning_tests.rs`**:
  - Verify `Begin` with `gen=0` rejection, idle `Commit`/`Savepoint`/`Rollback(sp)` errors, idle `Rollback(None)` success, and slot/generation fencing across `Db2BrokerBackend` (plus an env-gated live Db2 check when `VERTEBRA_CONFORMANCE_DB2_DSN` is set).

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --test broker_pinning_tests
```

## Acceptance Criteria

- `Db2BrokerBackend` pins `PooledDb2Connection` per `(pool_id, lease_slot)` with `lease_generation` fencing and pool-close draining.
- `broker_pinning_tests` passes with zero errors.

## Notes & Discoveries

- Calling `conn.return_to_pool().await` after `Commit`, `Rollback`, or stale eviction preserves `Db2PoolCore` borrowed-slot accounting.
- `Db2BrokerBackend` keeps `Db2StatementRunner::run_statement_materializing_lobs` on both pinned and unpinned `Execute` paths so progressive LOB materialization (`drda_replay.rs`) remains intact.
- Caveat: `db2_broker_live_conformance_pinned_transaction_atomicity` is gated on `VERTEBRA_CONFORMANCE_DB2_DSN` and was not exercised against a live Db2 server; offline DRDA loopback tests verify protocol behavior.
- Caveat: full-workspace `make lint` failed on read-only `~/.cache/uv` in the sandbox (`_lint-fix` Ruff step); Rust checks (`cargo fmt --check` and `cargo clippy --all-targets -- -D warnings` on `vertebra-db2`) and all `vertebra-db2` tests passed.
