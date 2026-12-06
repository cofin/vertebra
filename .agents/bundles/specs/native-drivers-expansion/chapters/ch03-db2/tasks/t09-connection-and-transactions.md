---
type: Task
id: "ch03-db2:t09"
chapter_id: ch03-db2
title: "Implement Db2Connection, transactions, and savepoints"
description: "Wrap an opened upstream session in Db2Connection with plan cache, auto-commit transaction control, savepoints, and identifier validation."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t08"
read_set:
  - "src/rs/vertebra-db/src/py_cursor.rs:11-60"
  - "src/rs/vertebra-oracle/src/pool.rs:1-80"
files:
  - src/rs/vertebra-db2/src/connection.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 220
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
  - id: py-cursor
    resource: src/rs/vertebra-db/src/py_cursor.rs
    title: "Shared bounded PlanLruCache for SQL plans"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native cursor, single runner, and connection-scoped lease rules"
  - id: crate-justybase-db2
    resource: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
    title: "Pure-Rust DRDA client crate for IBM Db2 LUW"
tags:
  - db2
  - rust
  - transactions
---

# Implement `Db2Connection`, transactions, and savepoints

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/connection.rs` and add `pub mod connection;` to `src/lib.rs`. `Db2Connection` owns one live upstream session, plan cache, and connection-scoped transaction state [^adr-006] [^crate-justybase-db2]. The local name avoids a clash with the upstream `Db2Session` re-export. Pooling belongs to `t10`.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_cursor.rs:11-60` [^py-cursor]
- `src/rs/vertebra-oracle/src/pool.rs:1-80`

## Symbol & Signature Contracts

```rust
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedPlanEntry { pub sql: Box<str>, pub param_count: usize }

pub struct Db2Connection {
    pub config: Arc<Db2ClientConfig>,
    pub cancel: Db2CancelHandle,
    pub in_transaction: bool,
    pub broken: bool,
    pub plan_cache: PlanLruCache<PreparedPlanEntry>,
    upstream: justybase_db2::Db2Session,
    secrets: Arc<Db2StagedSecrets>,
    token_file: Option<vertebra_db::temp_secret::TempSecretFile>,
}

impl Db2Connection {
    pub async fn open(config: Arc<Db2ClientConfig>, secrets: Arc<Db2StagedSecrets>) -> Result<Self, Db2Error>;
    pub fn upstream_mut(&mut self) -> &mut justybase_db2::Db2Session;
    pub async fn begin(&mut self, isolation_level: Option<&str>) -> Result<(), Db2Error>;
    pub async fn commit(&mut self) -> Result<(), Db2Error>;
    pub async fn rollback(&mut self) -> Result<(), Db2Error>;
    pub async fn savepoint(&mut self, name: &str) -> Result<(), Db2Error>;
    pub async fn rollback_to_savepoint(&mut self, name: &str) -> Result<(), Db2Error>;
    pub async fn release_savepoint(&mut self, name: &str) -> Result<(), Db2Error>;
    pub async fn ping(&mut self) -> Result<(), Db2Error>;
    pub async fn close(&mut self) -> Result<(), Db2Error>;
}

pub fn parse_isolation_level(raw: &str) -> Result<justybase_db2::Db2IsolationLevel, Db2Error>;
pub fn validate_identifier(name: &str) -> Result<(), Db2Error>;
```

- `open` calls `open_drda_connection` (`t08`), keeps the per-connect token file and the secrets `Arc`, and applies `SET CURRENT SCHEMA` through `upstream.set_current_schema` when `current_schema` is set.
- `begin` uses `set_auto_commit(false)` plus `set_current_isolation` instead of `begin_transaction()`, because `Db2Transaction` exposes only materialized `query*` and streaming needs `Db2Session::query_stream*`.
- `commit` and `rollback` call upstream `commit()`/`rollback()` and restore `set_auto_commit(true)`.
- Savepoints run `SAVEPOINT <name> ON ROLLBACK RETAIN CURSORS`, `ROLLBACK TO SAVEPOINT <name>`, and `RELEASE SAVEPOINT <name>` through upstream `execute`.
- `parse_isolation_level` maps `UR`/`READ UNCOMMITTED`, `CS`/`READ COMMITTED`, `RS`/`REPEATABLE READ`, `RR`/`SERIALIZABLE`; `Db2IsolationLevel` is `#[non_exhaustive]`, so only these four variants are constructed.
- Any upstream `Transport`, `ConnectionClosed`, or `Protocol` error, or `upstream.is_closed()` after a call, sets `broken = true`.

## Edge Cases & Error Semantics

- `validate_identifier` accepts `^[A-Za-z_][A-Za-z0-9_]{0,127}$`; quotes, spaces, semicolons, and leading digits fail with `Db2Error::programming`.
- Unknown isolation strings fail with `Db2Error::config` before any SQL.
- `close` marks the cancel handle closed and is idempotent.

## Public-Seam Test Blueprint

- `test_validate_identifier_accepts_db2_names_and_rejects_injection`.
- `test_parse_isolation_level_aliases_and_unknown`.
- `test_plan_cache_lru_eviction_and_reuse`.
- `test_broken_flag_set_for_transport_errors` (pure helper `marks_broken(&Db2Error)`).

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib connection:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- Transactions keep streaming available by using auto-commit control, never `Db2Transaction`.
- Savepoint and schema identifiers are validated before SQL is built.
- Each connection holds the staged secrets and its own token file for its lifetime.

## Notes & Discoveries

- Keeping `set_auto_commit(false)` for explicit transactions instead of `Db2Transaction` preserves `Db2Session::query_stream*` inside transactions for `t12` and `t13`.

[^py-cursor]: `src/rs/vertebra-db/src/py_cursor.rs` — Shared bounded PlanLruCache for SQL plans.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native cursor, single runner, and connection-scoped lease rules.
[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3 — Pure-Rust DRDA client crate for IBM Db2 LUW.
