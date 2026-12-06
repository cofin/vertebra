---
type: Task
id: "ch03-db2:t11"
chapter_id: ch03-db2
title: "Implement the shared-memory checkout broker backend"
description: "Add DIALECT_TAG_DB2 = 15 and Db2BrokerBackend with ShmLeaseTable, statement cache, and BrokerEngineCapsule export."
worksheet_format: full
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t10"
read_set:
  - "src/rs/vertebra-mssql/src/broker.rs:1-100"
  - "src/rs/vertebra-core/src/broker.rs:92-101"
files:
  - src/rs/vertebra-db2/src/broker.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 210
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
  - id: mssql-broker
    resource: src/rs/vertebra-mssql/src/broker.rs
    title: "Reference ShmLeaseTable and BrokerPoolRegistry backend"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native cursor, single runner, and connection-scoped lease rules"
tags:
  - db2
  - rust
  - broker
  - shm
---

# Implement the shared-memory checkout broker backend

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/broker.rs` and add `pub mod broker;` to `src/lib.rs`. Model it on `vertebra-mssql/src/broker.rs` [^mssql-broker] without editing `vertebra-core`.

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

- `new(pool_size: u32, max_overflow: u32, stmt_capacity: u32) -> Result<Self, Db2Error>` sizes a `ShmRegion` with `ShmLeaseTable::required_size_with_statements`.
- `new_capsule_backend() -> Self` skips the eager lease table.
- `acquire_lease(worker_pid, ttl_ns, timeout) -> Result<LeaseGrant, Db2Error>` tags grants with `u64::from(DIALECT_TAG_DB2)`; `release_lease(grant)`; `lease_stats()`; `statement_cache_stats()`.
- `resolve_cached_qmark_count(raw_sql) -> usize` caches under `DIALECT_TAG_DB2 as u8` when the SQL fits the entry limit.
- Implement `BrokerEngineBackend` and `BrokerPoolBackend`, parsing DSNs with `parse_db2_dsn`.
- `LeaseGuard` from `vertebra-db` releases the lease on close, error, cancellation, or drop [^adr-006].

## Edge Cases & Error Semantics

- Lease calls on a capsule backend return `Db2Error::config`.
- `pool_size == 0` clamps to `1`.
- Double release returns a mapped `BrokerError`.
- Closing a pool ID removes it from the registry; repeat closes are no-ops.

## Public-Seam Test Blueprint

- `test_dialect_tag_db2_equals_15`.
- `test_acquire_and_release_lease_updates_stats`.
- `test_lease_exhaustion_times_out_cleanly`.
- `test_capsule_backend_rejects_direct_lease`.
- `test_statement_cache_skips_oversized_sql`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib broker:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- `DIALECT_TAG_DB2 == 15`, matching Python `DB2_DIALECT_TAG`.
- Lease paths pass with no leaked `/dev/shm` segments.

## Notes & Discoveries

- `BrokerPoolRegistry` in `vertebra-db` already recovers `RwLock` poisoning with `PoisonError::into_inner`; no crate-local lock wrapper is needed here.

[^mssql-broker]: `src/rs/vertebra-mssql/src/broker.rs` — Reference ShmLeaseTable and BrokerPoolRegistry backend.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native cursor, single runner, and connection-scoped lease rules.
