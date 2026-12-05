---
type: Task
id: "ch03-db2:t07"
chapter_id: ch03-db2
title: "Implement connection pool, transactions, and statement cache"
description: "Add Db2PoolCore, checkout/return lifecycle, prepared statement LRU cache, and explicit transaction and savepoint state tracking."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t06"
read_set:
  - "src/rs/vertebra-oracle/src/pool.rs:1-80"
  - "src/rs/vertebra-db/src/py_cursor.rs:11-60"
files:
  - src/rs/vertebra-db2/src/pool.rs
tests: []
estimated_loc: 235
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: py-cursor
    resource: src/rs/vertebra-db/src/py_cursor.rs
    title: "Shared bounded PlanLruCache for SQL plans"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Connection-scoped checkout lease contract"
tags:
  - db2
  - rust
  - pooling
  - transactions
---

# Implement connection pool, transactions, and statement cache

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/pool.rs` managing physical Db2 DRDA connections, checkout/return pooling, bounded prepared-statement metadata caching (`PlanLruCache`), and explicit transaction/savepoint state [^py-cursor] [^adr-006]. Include inline `#[cfg(test)] mod tests`. Shared-memory broker lease coordination belongs in `t08`.

## Bounded Read Manifest

- `src/rs/vertebra-oracle/src/pool.rs:1-80`
- `src/rs/vertebra-db/src/py_cursor.rs:11-60`

## Symbol & Signature Contracts

```rust
#[derive(Clone, Debug)]
pub struct Db2PoolOptions {
    pub min_size: u32,
    pub max_size: u32,
    pub acquire_timeout: Duration,
    pub statement_cache_capacity: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedPlanEntry {
    pub sql: Box<str>,
    pub param_count: usize,
    pub package_section: Option<u16>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolMetrics {
    pub min_size: u32,
    pub max_size: u32,
    pub total_size: u32,
    pub idle_size: u32,
    pub borrowed_size: u32,
    pub closed: bool,
}

pub struct Db2Session {
    pub config: Arc<Db2ClientConfig>,
    pub cancel_handle: Db2CancelHandle,
    pub in_transaction: bool,
    pub broken: bool,
    pub plan_cache: PlanLruCache<PreparedPlanEntry>,
    /* wraps live upstream justybase_db2::Db2Session + Vec<TempSecretFile> guards */
}

pub struct Db2PoolCore { /* Arc<Inner> managing idle queue, waiter notifications, capacity counter, closed flag */ }
```

- `Db2PoolCore::new(config: Db2ClientConfig, options: Db2PoolOptions) -> Result<Self, Db2Error>`.
- `Db2PoolCore::acquire(&self) -> Result<PooledDb2Session, Db2Error>` (async):
  - Rejects immediately with `Db2Error::config` when closed.
  - Reuses a healthy idle session, opens a new session via `open_drda_connection` when `total_size < max_size`, or waits up to `acquire_timeout` using `tokio::sync::Notify` before returning `Db2Error::pool_exhausted`.
- `Db2PoolCore::metrics(&self) -> PoolMetrics` and `Db2PoolCore::close(&self)` (async and sync helper).
- `PooledDb2Session` rolls back any open transaction on drop/return (or marks the session broken and discards it if rollback fails or connection I/O errored).
- `Db2Session` transaction helpers:
  - `begin(&mut self, isolation_level: Option<&str>) -> Result<(), Db2Error>` (validates isolation levels: `UR`, `CS`, `RS`, `RR`, or SQL standard aliases; uses `upstream.set_auto_commit(false)` and `upstream.set_current_isolation(Db2IsolationLevel::...)` rather than `begin_transaction()` because `justybase_db2::Db2Transaction` exposes only materialized `query*` while `Db2Session` supports streaming `query_stream*`).
  - `commit(&mut self) -> Result<(), Db2Error>` and `rollback(&mut self) -> Result<(), Db2Error>` (call `upstream.commit().await` / `upstream.rollback().await` and restore `set_auto_commit(true)`).
  - `savepoint(&mut self, name: &str)`, `rollback_to_savepoint(&mut self, name: &str)`, `release_savepoint(&mut self, name: &str)` using strict Db2 identifier validation (`^[A-Za-z_][A-Za-z0-9_]{0,127}$`) with `SAVEPOINT <name> ON ROLLBACK RETAIN CURSORS`.
- If `config.current_schema` is set, apply `SET CURRENT SCHEMA = "<schema>"` once on connection open after validating the schema identifier.

## Edge Cases & Error Semantics

- Returning a dirty session (`in_transaction == true`) triggers rollback before returning it to the idle queue; a broken or cancelled session is closed and decrements `total_size`.
- Closing the pool sets `closed = true`, drains idle sessions, wakes blocked waiters so they receive `InterfaceError`, and causes returned borrowed sessions to drop immediately.
- Reject invalid savepoint names containing quotes, spaces, semicolons, or leading digits with `Db2Error::programming`.
- Reject unknown isolation level strings with `Db2Error::config` without emitting SQL.
- Enforce `pool_max_size >= 1` and `pool_min_size <= pool_max_size`.

## Public-Seam Test Blueprint

Add inline `#[cfg(test)] mod tests`:
- `test_validate_savepoint_and_schema_identifiers`: accepts valid Db2 names and rejects SQL injection payloads.
- `test_isolation_level_mapping`: checks `UR`/`CS`/`RS`/`RR` and standard SQL aliases plus unknown rejection.
- `test_plan_cache_lru_eviction_and_reuse`.
- `test_pool_exhaustion_timeout_returns_pool_exhausted_error` (using an injected fake opener trait in unit tests).
- `test_pool_close_wakes_waiters_and_drops_idle_sessions`.
- `test_broken_session_discarded_and_capacity_recovered`.

## Verification

Run targeted Rust tests once `t13` wires `src/lib.rs`:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 pool::tests --quiet
```

## Acceptance Criteria

- Pool enforces `max_size`, waits up to `acquire_timeout`, and recovers capacity whenever a broken session drops.
- Dirty transactions roll back or discard on return to pool.
- Savepoint and `current_schema` identifiers are validated before SQL formatting.

## Notes & Discoveries

- Use `tokio::sync::Notify` + `Mutex` state counter in `Db2PoolCore` for clear accounting of `total_size`, `idle_size`, and `borrowed_size`.

[^py-cursor]: `src/rs/vertebra-db/src/py_cursor.rs` — Bounded `PlanLruCache` keyed by SQL text.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Connection checkout lifecycle rules.
