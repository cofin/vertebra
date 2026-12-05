---
type: Task
id: "ch03-db2:t08"
chapter_id: ch03-db2
title: "Implement shared-memory checkout broker backend"
description: "Add DIALECT_TAG_DB2 = 15, Db2BrokerBackend with ShmLeaseTable, statement cache, and BrokerEngineCapsule export."
worksheet_format: full
status: draft
state: pending
priority: P2
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t07"
read_set:
  - "src/rs/vertebra-mssql/src/broker.rs:1-100"
  - "src/rs/vertebra-core/src/broker.rs:92-101"
files:
  - src/rs/vertebra-db2/src/broker.rs
tests: []
estimated_loc: 210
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
  - id: mssql-broker
    resource: src/rs/vertebra-mssql/src/broker.rs
    title: "Reference ShmLeaseTable and BrokerPoolRegistry backend"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Best-effort checkout broker lease semantics"
tags:
  - db2
  - rust
  - broker
  - shm
---

# Implement shared-memory checkout broker backend

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/broker.rs` defining `DIALECT_TAG_DB2: u16 = 15` and `Db2BrokerBackend` modeled on `vertebra-mssql/src/broker.rs` [^mssql-broker]. Support connection-scoped checkout leases (`ShmLeaseTable`), statement plan caching (`ShmStatementCache`), and the `vertebra.BrokerEngineCapsule` backend interface without modifying `vertebra-core`. Include inline `#[cfg(test)] mod tests`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/broker.rs:1-100`
- `src/rs/vertebra-core/src/broker.rs:92-101`

## Symbol & Signature Contracts

```rust
pub const DIALECT_TAG_DB2: u16 = 15;

#[derive(Clone)]
pub struct Db2BrokerBackend {
    lease_table: Option<Arc<ShmLeaseTable>>,
    stmt_cache: Option<Arc<ShmStatementCache>>,
    pools: Arc<BrokerPoolRegistry<Db2PoolCore>>,
}
```

- `Db2BrokerBackend::new(pool_size: u32, max_overflow: u32, stmt_capacity: u32) -> Result<Self, Db2Error>`: allocates a `ShmRegion` sized via `ShmLeaseTable::required_size_with_statements` and initializes `ShmLeaseTable` + optional `ShmStatementCache`.
- `Db2BrokerBackend::new_capsule_backend() -> Self`: lightweight lazy backend for `broker_engine_capsule()` that skips eager client `ShmLeaseTable` allocation.
- `acquire_lease(&self, worker_pid: u32, ttl_ns: u64, timeout: Duration) -> Result<LeaseGrant, Db2Error>` tagging grants with `u64::from(DIALECT_TAG_DB2)`.
- `release_lease(&self, grant: LeaseGrant) -> Result<(), Db2Error>`.
- `lease_stats(&self) -> Result<LeaseTableStats, Db2Error>` and `statement_cache_stats(&self) -> Option<StatementCacheStats>`.
- `resolve_cached_qmark_count(&self, raw_sql: &str) -> usize`: looks up or records SQL metadata in `ShmStatementCache` under `DIALECT_TAG_DB2 as u8` when the text fits inside the shared-memory entry limit.
- Implement `BrokerEngineBackend` (and `BrokerPoolBackend`) on `Db2BrokerBackend` so cross-process `new_broker_engine_pycapsule` exports cleanly, parsing `db2://` and `db2s://` DSNs via `parse_db2_dsn`.
- Ensure `LeaseGuard` from `vertebra-db` wraps optional Python release callbacks cleanly so close, error, cancellation, or drop without `close()` always releases the checkout lease [^adr-006].

## Edge Cases & Error Semantics

- Calling `acquire_lease` or `release_lease` on a lazy capsule backend (`lease_table: None`) returns `Db2Error::config` rather than panicking.
- `pool_size == 0` clamps to `1` during `ShmRegion` calculation.
- Releasing a lease twice surfaces a structured `Db2Error` mapped from `BrokerError` without aborting.
- Closing a broker pool ID removes it from `BrokerPoolRegistry` and runs `close()` idempotently.

## Public-Seam Test Blueprint

Add inline `#[cfg(test)] mod tests`:
- `test_dialect_tag_db2_equals_15`.
- `test_acquire_and_release_lease_updates_stats`.
- `test_lease_exhaustion_times_out_cleanly`.
- `test_capsule_backend_rejects_direct_lease_without_table`.
- `test_statement_cache_caches_short_sql_and_skips_oversized_sql`.

## Verification

Run targeted Rust tests once `t13` wires `src/lib.rs`:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 broker::tests --quiet
```

## Acceptance Criteria

- `DIALECT_TAG_DB2` equals `15`, matching Python `DB2_DIALECT_TAG`.
- Checkout lease acquire, release, stats, and timeout error paths pass unit tests with zero leaked `/dev/shm` segments.
- `BrokerEngineBackend` compiles cleanly against `vertebra_db::new_broker_engine_pycapsule`.

## Notes & Discoveries

- Keeping `DIALECT_TAG_DB2` inside `vertebra-db2` follows `vertebra-redis` and `vertebra-valkey` and avoids unnecessary edits to `vertebra-core/src/broker.rs`.

[^mssql-broker]: `src/rs/vertebra-mssql/src/broker.rs` — Reference `ShmLeaseTable` and `BrokerPoolRegistry` implementation.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Best-effort checkout lease release guarantees.
