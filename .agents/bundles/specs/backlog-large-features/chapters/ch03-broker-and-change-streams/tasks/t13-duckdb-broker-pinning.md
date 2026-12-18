---
type: Task
id: "ch03:t13"
chapter_id: ch03-broker-and-change-streams
title: "Implement per-lease pinned transactions in DuckDBBrokerBackend (#417)"
description: "Pin cloned duckdb::Connection instances with per-slot TxJournal savepoint replay per (pool_id, lease_slot) in DuckDBBrokerBackend with generation fencing."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-duckdb/src/inner.rs:640-692"
  - "src/rs/vertebra-duckdb/src/inner.rs:1450-1625"
  - "src/rs/vertebra-duckdb/src/broker.rs:162-372"
  - "src/rs/vertebra-postgres/src/lib.rs:236-286"
  - "src/rs/vertebra-postgres/tests/broker_pinning_tests.rs:380-545"
files:
  - src/rs/vertebra-duckdb/src/inner.rs
  - src/rs/vertebra-duckdb/src/broker.rs
tests:
  - src/rs/vertebra-duckdb/tests/broker_pinning_tests.rs
estimated_loc: 230
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: deeff846a
sources:
  - id: duckdb-inner
    resource: "repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner"
    title: "DuckDB inner connection pool and TxJournal"
  - id: duckdb-broker
    resource: "repo:src/rs/vertebra-duckdb/src/broker.rs::DuckDBBrokerBackend"
    title: "DuckDB broker backend"
tags:
  - duckdb
  - broker
  - transactions
  - issue-417
completed_at: 2026-12-17T17:41:19Z
blocked_reason: null
---

# Task ch03:t13 — Implement per-lease pinned transactions in DuckDBBrokerBackend (#417)

## Objective & Scope Boundary

Add per-`(pool_id, lease_slot)` pinned `duckdb::Connection` transactions with `lease_generation` fencing to `DuckDBBrokerBackend` [^duckdb-broker] and `DuckDBInner` [^duckdb-inner] for GitHub issue `#417`.

## Bounded Read Manifest

- `src/rs/vertebra-duckdb/src/inner.rs:640-692` (`clone_seed` and `DuckDBInner::open_with_pool_options`)
- `src/rs/vertebra-duckdb/src/inner.rs:1450-1625` (`begin_tx`, `commit_tx`, `rollback_tx`, `savepoint_tx`, `rollback_to_savepoint_tx`, `TxJournal`)
- `src/rs/vertebra-duckdb/src/broker.rs:162-372` (`DuckDBBrokerBackend` `BrokerPoolBackend` impl)
- `src/rs/vertebra-postgres/src/lib.rs:236-286` (`PinnedSlotState` reference layout)
- `src/rs/vertebra-postgres/tests/broker_pinning_tests.rs:380-545` (lifecycle and fencing contract)

## Symbol & Signature Contracts

1. **`src/rs/vertebra-duckdb/src/inner.rs`**:
   - Add `pub(crate) fn clone_pinned_connection(&self) -> Result<Connection, DuckDBClientError>` that clones from `self.clone_seed` (or `self.writer` if `clone_seed` is `None`), runs `apply_session_bootstrap`, and sets `statement_cache_size`.
   - Make `TxJournal` / `TxLogOp` `pub(crate)` (or expose `pub(crate) struct PinnedDuckTx { conn: Connection, journal: TxJournal }` with `execute_sql`, `query_sql`, `query_arrow_payload`, `savepoint`, `rollback_to_savepoint`, `commit`, `rollback` reusing `execute_statement_on_conn` and `query_rows_on_conn`).
2. **`src/rs/vertebra-duckdb/src/broker.rs`**:
   - Add `pinned: Mutex<HashMap<(u64, u32), PinnedSlotState>>` on `DuckDBBrokerBackend` holding `(lease_generation, PinnedDuckTx)`.
   - **`DbRpcOp::Begin`**: Reject `lease_generation == 0`, clone a fresh `Connection` via `entry.inner.clone_pinned_connection()`, run `BEGIN TRANSACTION`, and install under `(pool_id, lease_slot)`.
   - **`DbRpcOp::Execute`**: Run against the pinned `Connection` (recording mutating ops in the pinned `TxJournal`) when `lease_generation` matches an active pin; reject stale generations; evict/rollback stale lower-generation entries on higher generation; run unleased (`0, 0`) or unpinned queries against `entry.inner` on a separate connection.
   - **`DbRpcOp::Savepoint` & `DbRpcOp::Rollback(Some(sp))`**: Record savepoints / replay `ROLLBACK; BEGIN TRANSACTION` + journaled ops on that slot's pinned `Connection` without disturbing `entry.inner`'s writer or other pinned slots.
   - **`DbRpcOp::Commit` & `DbRpcOp::Rollback(None)`**: Take the pinned `Connection`, execute `COMMIT` / `ROLLBACK`, bump `entry.inner.schema_epoch`, and drop cleanly (idle `Rollback(None)` succeeds; idle `Commit` errors).
   - **`close_pool(pool_id)`**: Drain and roll back all pinned `Connection`s for `pool_id` before `entry.inner.close_all()`.

## Edge Cases & Error Semantics

- **Concurrent `:memory:` & File Isolation**: `Connection::try_clone()` shares the same in-memory or file-backed DuckDB catalog with independent MVCC snapshots per connection, so Worker 1's uncommitted `INSERT` on `(slot=0, gen=1)` is invisible to Worker 2 on `(slot=1, gen=1)` and unleased `(0, 0)` until `Commit`.
- **Expired Lease Rollback**: `Rollback(None)` with bumped `lease_generation >= pinned_gen` rolls back and drops the pinned connection, discarding uncommitted writes.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-duckdb/tests/broker_pinning_tests.rs`**:
  - Exercise real `:memory:` and `tempfile` DuckDB pools (`max_size = 4`) through `DuckDBBrokerBackend`:
  - Verify interleaved transactions on `(slot=0, gen=1)` and `(slot=1, gen=1)` stay isolated (uncommitted inserts invisible across slots and unleased `(0, 0)`), `Savepoint` + `Rollback(sp)` + `Commit` work on the pinned connection, stale generation is rejected, bumped generation `Rollback` rolls back uncommitted rows, and `close_pool` drains active pins.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-duckdb --test broker_pinning_tests
```

## Acceptance Criteria

- `DuckDBBrokerBackend` isolates interleaved per-lease transactions across cloned DuckDB connections and rolls back expired leases.
- `broker_pinning_tests` passes with zero errors.

## Notes & Discoveries

- DuckDB lacks native SQL `SAVEPOINT`, so each pinned connection carries its own `TxJournal` to replay `ROLLBACK; BEGIN TRANSACTION` on `Rollback(Some(sp))`.
- Added `PinnedDuckTx` and `DuckDBInner::clone_pinned_connection` / `begin_pinned_tx` in `src/rs/vertebra-duckdb/src/inner.rs`, reusing `replay_tx_ops`, `execute_statement_on_conn`, `query_rows_on_conn`, and `query_arrow_payload_on_conn`.
- Added `pinned: Mutex<HashMap<(u64, u32), PinnedSlotState>>` with `high_water_gen` + `begin_seq` watermark fencing in `DuckDBBrokerBackend` (`src/rs/vertebra-duckdb/src/broker.rs`), draining and rolling back active pins in `close_pool` before `entry.inner.close_all()`.
- Workspace-wide `make lint` was blocked in `vertebra-sqlite/src/worker.rs` (owned by concurrent `ch03:t14`) and required `UV_CACHE_DIR=/tmp/uv-cache` in the sandbox; scoped `cargo fmt`, `cargo clippy --all-targets -- -D warnings`, and `vertebra-duckdb` tests all passed.
