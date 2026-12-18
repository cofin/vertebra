---
type: Task
id: "ch03:t14"
chapter_id: ch03-broker-and-change-streams
title: "Implement per-lease pinned transactions in SqliteBrokerBackend (#417)"
description: "Pin dedicated rusqlite::Connection instances for file/shared-cache pools and generation-fenced writer ownership for plain :memory: pools in SqliteBrokerBackend."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-sqlite/src/worker.rs:251-298"
  - "src/rs/vertebra-sqlite/src/worker.rs:833-890"
  - "src/rs/vertebra-sqlite/src/worker.rs:1376-1430"
  - "src/rs/vertebra-sqlite/src/broker.rs:173-405"
  - "src/rs/vertebra-postgres/src/lib.rs:236-286"
files:
  - src/rs/vertebra-sqlite/src/worker.rs
  - src/rs/vertebra-sqlite/src/broker.rs
tests:
  - src/rs/vertebra-sqlite/tests/broker_pinning_tests.rs
estimated_loc: 230
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: deeff846a
sources:
  - id: sqlite-worker
    resource: "repo:src/rs/vertebra-sqlite/src/worker.rs::SqlitePool"
    title: "SQLite connection pool and worker slots"
  - id: sqlite-broker
    resource: "repo:src/rs/vertebra-sqlite/src/broker.rs::SqliteBrokerBackend"
    title: "SQLite broker backend"
tags:
  - sqlite
  - broker
  - transactions
  - issue-417
completed_at: 2026-12-17T17:46:11Z
blocked_reason: null
---

# Task ch03:t14 — Implement per-lease pinned transactions in SqliteBrokerBackend (#417)

## Objective & Scope Boundary

Add per-`(pool_id, lease_slot)` pinned transactions with `lease_generation` fencing to `SqliteBrokerBackend` [^sqlite-broker] and `SqlitePool` [^sqlite-worker] for GitHub issue `#417`.

## Bounded Read Manifest

- `src/rs/vertebra-sqlite/src/worker.rs:251-298` (`open_worker_connection`)
- `src/rs/vertebra-sqlite/src/worker.rs:833-890` (`SqlitePool`)
- `src/rs/vertebra-sqlite/src/worker.rs:1376-1430` (`begin`, `commit`, `rollback`)
- `src/rs/vertebra-sqlite/src/broker.rs:173-405` (`SqliteBrokerBackend` `BrokerPoolBackend` impl)
- `src/rs/vertebra-postgres/src/lib.rs:236-286` (`PinnedSlotState` reference layout)

## Symbol & Signature Contracts

1. **`src/rs/vertebra-sqlite/src/worker.rs`**:
   - Expose `pub(crate) fn is_plain_in_memory(&self) -> bool` and `pub(crate) fn open_pinned_connection(&self) -> Result<Connection, SqliteClientError>` calling `open_worker_connection(&self.config, true)` for file-backed and shared-cache URI databases (returning an error if called on plain `:memory:`).
   - Expose `pub(crate) fn execute_on_conn(conn: &mut Connection, sql: &str, params: &BoundParams) -> Result<usize, SqliteClientError>` and `pub(crate) fn select_to_arrow_on_conn(conn: &mut Connection, sql: &str, params: &BoundParams, batch_size: usize) -> Result<ArrowResultPayload, SqliteClientError>` reusing existing `run_statement` / `execute_select_to_arrow`.
2. **`src/rs/vertebra-sqlite/src/broker.rs`**:
   - Add `pinned: Mutex<HashMap<(u64, u32), PinnedSlotState>>` on `SqliteBrokerBackend`.
   - For file-backed and shared-cache URI pools (`!pool.is_plain_in_memory()`): each `Begin` with `lease_generation > 0` opens and pins a dedicated `rusqlite::Connection` (`BEGIN [DEFERRED|IMMEDIATE|EXCLUSIVE]`) under `(pool_id, lease_slot)`. Default `req.sql == None` to `"DEFERRED"` (`BEGIN DEFERRED`), reserving `"IMMEDIATE"` for explicit `BEGIN IMMEDIATE` SQL or plain `:memory:` pools, so `max_size > 1` workers in WAL mode avoid blocking on the single WAL write lock (`SQLITE_BUSY`).
   - For plain `:memory:` pools (where separate `open_in_memory()` connections do not share tables): pin `(pool_id, lease_slot, lease_generation)` onto the `SqlitePool` writer slot. Reject concurrent `Begin` or mutating unleased `Execute` from other slots while a pinned transaction is open, and enforce stale-generation rejection and bumped-generation `Rollback` cleanup.
   - Implement `Savepoint`, `Rollback(Some(sp))`, `Commit`, `Rollback(None)` (idempotent when idle), stale-generation error (`"stale lease generation"`), higher-generation eviction, and `close_pool` draining.

## Edge Cases & Error Semantics

- **Shared-Cache & WAL Isolation**: On file-backed WAL pools, `DbRpcOp::Begin` with `req.sql == None` executes `BEGIN DEFERRED`, so Worker 1 holding an uncommitted `BEGIN` (`DEFERRED`) + `INSERT` on `(slot=0, gen=1)` is isolated from Worker 2's concurrent `BEGIN` (`DEFERRED`) + `SELECT` on `(slot=1, gen=1)` and unleased `(0, 0)` reads without triggering `SQLITE_BUSY`. Explicit `BEGIN IMMEDIATE` / `BEGIN EXCLUSIVE` in `req.sql` is preserved verbatim.
- **Plain `:memory:` Fencing**: Plain `:memory:` refuses cross-slot transaction corruption cleanly instead of silently committing another worker's transaction.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-sqlite/tests/broker_pinning_tests.rs`**:
  - Exercise file-backed WAL (`tempfile`) pools (`max_size = 4`) and plain `:memory:` pools through `SqliteBrokerBackend`:
  - Verify interleaved `(slot=0, gen=1)` and `(slot=1, gen=1)` transaction isolation, `Savepoint` + `Rollback(sp)` + `Commit`, unleased `(0, 0)` isolation, stale generation rejection, bumped generation `Rollback` rollback, and `close_pool` cleanup.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sqlite --test broker_pinning_tests
```

## Acceptance Criteria

- `SqliteBrokerBackend` isolates per-lease transactions on file/shared-cache pools, fences `:memory:` writer ownership, and rolls back expired leases.
- `broker_pinning_tests` passes with zero errors.

## Notes & Discoveries

- Separate `Connection::open_in_memory()` calls open distinct SQLite databases, so plain `:memory:` keeps transactions on the fenced writer while file/shared-cache pools pin dedicated `rusqlite::Connection` handles.
- Verification ran `cargo fmt`/`cargo clippy` on `vertebra-sqlite`, `make lint-rs`, `UV_CACHE_DIR=/tmp/uv-cache make review-check`, and `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sqlite` (24 unit + 4 `broker_pinning_tests` + 33 `sqlite_client` tests passed); full `make lint` (`_lint-fix` + `stubtest`) was not run to avoid mutating parallel workers' in-progress Rust crates and because `.venv`'s prebuilt `_sqlite` extension needs `make dev` to match current `.pyi` cursor context-manager stubs (4 pre-existing `test_cursor.py` context-manager failures observed in `pytest`).
