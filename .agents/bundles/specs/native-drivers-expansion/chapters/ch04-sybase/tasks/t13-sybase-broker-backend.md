---
type: Task
id: "ch04-sybase:t13"
chapter_id: ch04-sybase
title: "Implement SybaseBrokerBackend with DIALECT_TAG_SYBASE = 16"
description: "Create broker.rs providing shared-memory connection lease tables, seqlock SQL rewrite plan cache, and BrokerEngineBackend capsule support for SAP ASE."
worksheet_format: compact
status: draft
state: pending
priority: P2
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t12"
read_set:
  - "src/rs/vertebra-mssql/src/broker.rs:1-120"
  - "src/rs/vertebra-db/src/broker_capsule.rs:1-80"
files:
  - src/rs/vertebra-sybase/src/broker.rs
tests:
  - src/rs/vertebra-sybase/src/broker.rs
estimated_loc: 185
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
    title: "Reference ShmLeaseTable and BrokerEngineBackend implementation"
  - id: db-broker-capsule
    resource: src/rs/vertebra-db/src/broker_capsule.rs
    title: "Shared BrokerEngineBackend trait and RPC framing helpers"
tags:
  - sybase
  - rust
  - broker
  - shm
---

# Implement `SybaseBrokerBackend` with `DIALECT_TAG_SYBASE = 16`

## Objective & Scope Boundary

Implement `src/rs/vertebra-sybase/src/broker.rs` defining `DIALECT_TAG_SYBASE: u16 = 16`, shared-memory lease management, statement cache integration, and `BrokerEngineBackend` for `broker_engine_capsule()`. Do not modify `vertebra-core`. Include inline `#[cfg(test)] mod tests`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/broker.rs:1-120`
- `src/rs/vertebra-db/src/broker_capsule.rs:1-80`

## Contracts & Edge Cases

- `pub const DIALECT_TAG_SYBASE: u16 = 16;` (matches `SYBASE_DIALECT_TAG` in Python `_common.py`).
- `#[derive(Clone)] pub struct SybaseBrokerBackend`:
  - `lease_table: Option<Arc<ShmLeaseTable>>`
  - `stmt_cache: Option<Arc<ShmStatementCache>>`
  - `pools: Arc<BrokerPoolRegistry<SybaseClient>>`
- Constructors:
  - `new(pool_size: u32, max_overflow: u32, stmt_capacity: u32) -> Result<Self, SybaseError>` allocates `ShmRegion::create(...)` and initializes `ShmLeaseTable::init_in_region_with_statements`.
  - `new_capsule_backend() -> Self` lazily constructs an empty `BrokerPoolRegistry` without allocating a client-side `ShmLeaseTable`.
- Methods:
  - `acquire_lease(&self, worker_pid: u32, ttl_ns: u64, timeout: Duration) -> Result<LeaseGrant, SybaseError>` tagging leases with `u64::from(DIALECT_TAG_SYBASE)`.
  - `release_lease(&self, grant: LeaseGrant) -> Result<(), SybaseError>`.
  - `lease_stats(&self) -> Result<LeaseTableStats, SybaseError>`.
  - `statement_cache_stats(&self) -> Option<StatementCacheStats>`.
  - `resolve_or_rewrite_sql(&self, raw_sql: &str) -> (String, usize)` looks up or stores rewritten `?` SQL under `DIALECT_TAG_SYBASE as u8`.
- Implement `BrokerEngineBackend` returning `DIALECT_TAG_SYBASE`, delegating pool lifecycle and RPC operations via `BrokerPoolRegistry` and `SybaseClient::execute_statement`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Dialect tag value | `DIALECT_TAG_SYBASE` | Equals `16` |
| Lease acquire and release | `pool_size = 1`, `max_overflow = 0` | First succeeds, second times out with `PoolExhausted`, release restores capacity |
| Statement cache hit | `resolve_or_rewrite_sql("SELECT :x")` twice | Returns `("SELECT ?", 1)` and increments cache hit stats |
| Capsule backend without table | `new_capsule_backend().acquire_lease(...)` | Returns `Err(InterfaceError)` without panic |

## Verification

Check Rust 2024 formatting. Compiled SHM lease tests run in `t15`.

```bash
rustfmt --edition 2024 --check src/rs/vertebra-sybase/src/broker.rs
```

## Acceptance Criteria

- [ ] `DIALECT_TAG_SYBASE` equals `16` with zero edits to `vertebra-core`.
- [ ] Lease acquire, exhaustion timeout, and release work against `ShmLeaseTable`.
- [ ] `BrokerEngineBackend` supports `new_broker_engine_pycapsule`.
- [ ] Inline `#[cfg(test)] mod tests` covers all four matrix rows.
