---
type: Task
id: "ch03-db2:t10"
chapter_id: ch03-db2
title: "Implement the Db2 connection pool"
description: "Add Db2PoolSettings and Db2PoolCore with bounded checkout, acquire timeout, dirty-session rollback, broken-session discard, and close semantics."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t09"
read_set:
  - "src/rs/vertebra-oracle/src/pool.rs:1-80"
files:
  - src/rs/vertebra-db2/src/pool.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 240
plan_revision: 3
plan_commit: ca4b96e4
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
updated_at: "2026-12-05T23:30:00Z"
commit: null
sources:
  - id: oracle-pool
    resource: src/rs/vertebra-oracle/src/pool.rs
    title: "Reference pool accounting"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native cursor, single runner, and connection-scoped lease rules"
tags:
  - db2
  - rust
  - pooling
---

# Implement the Db2 connection pool

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/pool.rs` and add `pub mod pool;` to `src/lib.rs`. `Db2PoolCore` manages `Db2Connection` values (`t09`) [^oracle-pool] [^adr-006]. The local `Db2PoolSettings` name avoids a clash with the upstream `Db2PoolOptions` re-export; the upstream `Db2Pool` is not used.

## Bounded Read Manifest

- `src/rs/vertebra-oracle/src/pool.rs:1-80`

## Symbol & Signature Contracts

```rust
#[derive(Clone, Debug)]
pub struct Db2PoolSettings { pub min_size: u32, pub max_size: u32, pub acquire_timeout: Duration, pub statement_cache_capacity: usize }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolMetrics { pub min_size: u32, pub max_size: u32, pub total_size: u32, pub idle_size: u32, pub borrowed_size: u32, pub closed: bool }

pub trait Db2Opener: Send + Sync + 'static {
    fn open(&self) -> impl Future<Output = Result<Db2Connection, Db2Error>> + Send;
}

pub struct Db2PoolCore { /* Arc<Inner>: Mutex<state>, Notify, settings, opener, Arc<Db2StagedSecrets> */ }
pub struct PooledDb2Connection { /* Option<Db2Connection>, Arc<Inner> */ }

impl Db2PoolCore {
    pub fn new(config: Db2ClientConfig, settings: Db2PoolSettings) -> Result<Self, Db2Error>;
    pub async fn acquire(&self) -> Result<PooledDb2Connection, Db2Error>;
    pub fn metrics(&self) -> PoolMetrics;
    pub async fn close(&self);
}
```

- `new` stages secrets once with `Db2StagedSecrets::stage` and keeps the `Arc` for the pool lifetime, so every reconnect and interrupt finds the CA and static token files.
- `Db2Opener` lets unit tests inject a fake; production uses `Db2Connection::open`.
- `acquire` fails fast when closed, reuses a healthy idle connection, opens a new one under `max_size`, or waits on `Notify` until `acquire_timeout` and then returns `Db2Error::pool_exhausted`.
- A static GSSAPI token arrives with `max_size == 1` from `Db2ClientConfig::validate` (`t03`).
- Returning a connection rolls back `in_transaction` sessions; broken sessions, or a failed rollback, drop the connection and free capacity.

## Edge Cases & Error Semantics

- `close` drains idle connections, wakes waiters with `Db2Error::config("pool is closed")`, and drops connections returned later.
- `PooledDb2Connection` dropped without an explicit return spawns the rollback-and-return on `db_runtime_handle()`.

## Public-Seam Test Blueprint

- `test_pool_exhaustion_timeout_returns_pool_exhausted` (fake opener).
- `test_pool_close_wakes_waiters_and_drops_idle`.
- `test_broken_connection_discarded_and_capacity_recovered`.
- `test_metrics_track_idle_and_borrowed`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib pool:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- The pool enforces `max_size`, honors `acquire_timeout`, and recovers capacity after broken connections.
- Staged secret files live as long as the pool.

[^oracle-pool]: `src/rs/vertebra-oracle/src/pool.rs` — Reference pool accounting.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native cursor, single runner, and connection-scoped lease rules.
