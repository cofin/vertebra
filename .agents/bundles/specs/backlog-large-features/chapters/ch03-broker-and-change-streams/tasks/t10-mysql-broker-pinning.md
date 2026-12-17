---
type: Task
id: "ch03:t10"
chapter_id: ch03-broker-and-change-streams
title: "Implement per-lease pinned transactions in MySQLBrokerBackend (#417)"
description: "Pin mysql_async::Conn transactions per (pool_id, lease_slot) with lease_generation fencing, unleased autocommit isolation, and pool-close draining in vertebra-mysql."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-mysql/src/lib.rs:92-286"
  - "src/rs/vertebra-mysql/src/client.rs:590-703"
  - "src/rs/vertebra-mysql/src/client.rs:843-949"
  - "src/rs/vertebra-postgres/src/lib.rs:236-286"
  - "src/rs/vertebra-postgres/tests/broker_pinning_tests.rs:380-545"
files:
  - src/rs/vertebra-mysql/src/client.rs
  - src/rs/vertebra-mysql/src/lib.rs
tests:
  - src/rs/vertebra-mysql/tests/broker_pinning_tests.rs
estimated_loc: 230
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: deeff846a
sources:
  - id: mysql-lib
    resource: "repo:src/rs/vertebra-mysql/src/lib.rs::MySQLBrokerBackend"
    title: "MySQL broker backend and capsule entrypoint"
  - id: mysql-client
    resource: "repo:src/rs/vertebra-mysql/src/client.rs::MySQLClientCore"
    title: "MySQL client core and pool connection checkout"
tags:
  - mysql
  - broker
  - transactions
  - issue-417
completed_at: 2026-12-17T17:32:04Z
blocked_reason: null
---

# Task ch03:t10 — Implement per-lease pinned transactions in MySQLBrokerBackend (#417)

## Objective & Scope Boundary

Add per-`(pool_id, lease_slot)` pinned server transactions with `lease_generation` fencing to `MySQLBrokerBackend` [^mysql-lib] for GitHub issue `#417`, matching `PostgresBrokerBackend` semantics while keeping all pinning state inside `vertebra-mysql`.

## Bounded Read Manifest

- `src/rs/vertebra-mysql/src/lib.rs:92-286` (`MySQLBrokerBackend`, `BrokerPoolBackend` impl)
- `src/rs/vertebra-mysql/src/client.rs:590-703` (`get_pool`, `run_on_conn`, `execute_result_set`)
- `src/rs/vertebra-mysql/src/client.rs:843-949` (`begin`, `commit`, `rollback`, `savepoint`, `rollback_to_savepoint`)
- `src/rs/vertebra-postgres/src/lib.rs:236-286` (`PinnedSlotState` reference layout)
- `src/rs/vertebra-postgres/tests/broker_pinning_tests.rs:380-545` (lifecycle and fencing contract)

## Symbol & Signature Contracts

1. **`src/rs/vertebra-mysql/src/client.rs`**:
   - Add `pub(crate) async fn acquire_pool_conn(&self) -> Result<Conn, MySQLError>` calling `self.get_pool().await?.get_conn().await`.
   - Extract `pub(crate) async fn execute_result_set_on_conn(conn: &mut Conn, sql: String, params: Params) -> Result<DecodedResultSet, MySQLError>` from `execute_result_set` so both unpinned pool queries and pinned connections share the same MySQL result decoding without duplicating logic.
   - Expose `pub(crate) fn validate_savepoint_name(name: &str) -> Result<String, MySQLError>` reusing `validate_savepoint_identifier`.
2. **`src/rs/vertebra-mysql/src/lib.rs`**:
   - Add `pinned: StdMutex<HashMap<(u64, u32), PinnedSlotState>>` on `MySQLBrokerBackend` where `PinnedSlotState` stores `high_water_gen: u64`, `begin_seq: u64`, and `entry: Option<Arc<tokio::sync::Mutex<Option<(u64, Conn)>>>>`.
   - **`DbRpcOp::Begin`**: Reject `lease_generation == 0` with `Err(...)`, record `begin_seq` and take any prior slot connection for rollback-and-drop, acquire a fresh `Conn` via `core.acquire_pool_conn()`, execute `START TRANSACTION`, and install `(lease_generation, conn)` under `(pool_id, lease_slot)` (fencing concurrent `close_pool` or higher-generation races).
   - **`DbRpcOp::Execute`**: When `lease_generation > 0`, inspect `(pool_id, lease_slot)`. Reject `lease_generation < high_water_gen` with stale-generation error; if active and matching generation, execute on the pinned `Conn` via `execute_result_set_on_conn`; if newer generation replaced a stale entry, roll back and drop the stale `Conn` first before running on a separate pool connection; if unleased (`0, 0`) or no active tx, run via `core.execute_result_set` on a separate pool connection.
   - **`DbRpcOp::Savepoint` & `DbRpcOp::Rollback(Some(sp))`**: Require an active matching pinned `Conn` (returning `"cannot SAVEPOINT: no transaction is in progress"` / `"cannot ROLLBACK TO SAVEPOINT: no transaction is in progress"` when idle) and run `SAVEPOINT` / `ROLLBACK TO SAVEPOINT` on that pinned `Conn`.
   - **`DbRpcOp::Commit`**: Take the pinned `Conn`, run `COMMIT`, and drop (`return to pool`) cleanly; fail when idle.
   - **`DbRpcOp::Rollback(None)`**: Succeed idempotently when idle; when active for `lease_generation >= high_water_gen`, take the pinned `Conn`, run `ROLLBACK`, and drop cleanly (supporting `BrokerHost` crash recovery).
   - **`close_pool(pool_id)`**: Drain all `pinned` entries for `pool_id` (`ROLLBACK` + drop) before closing `MySQLClientCore`.

## Edge Cases & Error Semantics

- **Interleaved Multi-Worker Isolation (`pool_size >= 2`)**: Two workers acquiring `(slot=0, gen=1)` and `(slot=1, gen=1)` must hold distinct `mysql_async::Conn` connections so `Begin`/`Execute`/`Commit`/`Rollback` on slot 0 never affects slot 1.
- **Stale Generation Rejection**: Frames with `lease_generation < high_water_gen` must return a non-zero DBRPC error containing `"stale lease generation"` without running SQL.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-mysql/tests/broker_pinning_tests.rs`**:
  - Spin up a loopback mock MySQL wire server tracking distinct server connection IDs and executed statements.
  - Verify interleaved transactions on `(slot=0, gen=1)` and `(slot=1, gen=1)` with `max_size = 4` use distinct server connections, unleased `(0, 0)` runs on a separate connection, stale generation is rejected, bumped generation `Rollback` rolls back expired lease, and `close_pool` drains active pins.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mysql --test broker_pinning_tests
```

## Acceptance Criteria

- `MySQLBrokerBackend` isolates interleaved per-lease transactions across distinct pooled MySQL connections and rolls back expired leases.
- `broker_pinning_tests` passes with zero errors.

## Notes & Discoveries

- `mysql_async::Conn` commits or rolls back before returning to its `Pool` on drop when clean; explicitly issuing `ROLLBACK` before dropping on eviction or `close_pool` guarantees zero leaked locks.
- `make lint` passes TS (`biome`, `tsc`), Python (`ruff`, `mypy`, `pyright`, `check_extras`, `check_package_metadata`), and Rust (`cargo fmt`, `cargo clippy --workspace --all-targets`); global `stubtest` reports 22 pre-existing mismatches on unrelated stale `.venv` native extensions (`_bigquery`, `_mssql`, `_duckdb`, `_oracle`, `_postgres`, `_sqlite`), while `mypy.stubtest vertebra._mysql`, `make lint-rs`, `make review-check`, and `vertebra-mysql` unit/integration tests all pass.
