---
type: Task
id: "ch04-sybase:t25"
chapter_id: ch04-sybase
title: "Implement SybaseBrokerBackend with DIALECT_TAG_SYBASE = 16"
description: "Create broker.rs providing shared-memory lease tables, the SQL rewrite plan cache, and BrokerEngineBackend support for Sybase."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t24"
read_set:
  - "src/rs/vertebra-mssql/src/broker.rs:1-120"
  - "src/rs/vertebra-db/src/broker_capsule.rs:1-80"
files:
  - src/rs/vertebra-sybase/src/broker.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/broker.rs
estimated_loc: 300
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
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
updated_at: "2026-12-05T22:30:00Z"
commit: null
sources:
  - id: mssql-broker
    resource: src/rs/vertebra-mssql/src/broker.rs
    title: "Reference ShmLeaseTable and BrokerEngineBackend implementation"
  - id: db-broker-capsule
    resource: src/rs/vertebra-db/src/broker_capsule.rs
    title: "Shared BrokerEngineBackend trait and RPC framing helpers"
  - id: core-broker
    resource: src/rs/vertebra-core/src/broker.rs
    title: "BrokerError and ShmLeaseTable"
tags:
  - sybase
  - rust
  - broker
  - shm
---

# Implement SybaseBrokerBackend with DIALECT_TAG_SYBASE = 16

## Objective & Scope Boundary

Implement connection-scoped broker leases and the engine capsule backend without editing `vertebra-core`. Add `mod broker;` to `lib.rs`. [^mssql-broker] [^db-broker-capsule] [^core-broker]

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/broker.rs:1-120`
- `src/rs/vertebra-db/src/broker_capsule.rs:1-80`

## Contracts & Edge Cases

- `pub const DIALECT_TAG_SYBASE: u16 = 16;` matches `SYBASE_DIALECT_TAG` in Python.
- `#[derive(Clone)] pub struct SybaseBrokerBackend { lease_table: Option<Arc<ShmLeaseTable>>, stmt_cache: Option<Arc<ShmStatementCache>>, pools: Arc<BrokerPoolRegistry<SybaseClient>> }`.
- `new(pool_size, max_overflow, stmt_capacity)` allocates the region and calls `ShmLeaseTable::init_in_region_with_statements`; `new_capsule_backend()` builds only the pool registry.
- `acquire_lease(worker_pid, ttl_ns, timeout)` tags leases with `u64::from(DIALECT_TAG_SYBASE)`; `release_lease(grant)`; `lease_stats()`; `statement_cache_stats()`; `resolve_or_rewrite_sql(raw_sql) -> (String, usize)` caches rewrites under `DIALECT_TAG_SYBASE as u8`.
- `impl BrokerEngineBackend` returns `DIALECT_TAG_SYBASE` and routes RPC calls through `BrokerPoolRegistry` and `SybaseClient::execute_statement`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Tag | `DIALECT_TAG_SYBASE` | `16` |
| Lease exhaustion | `pool_size=1`, `max_overflow=0` | Second acquire returns `PoolExhausted`; release restores capacity |
| Rewrite cache | `resolve_or_rewrite_sql("SELECT :x")` twice | `("SELECT ?", 1)` and one cache hit |
| Capsule backend | `new_capsule_backend().acquire_lease(...)` | `Err(Interface)` without panic |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib broker:: --quiet
```

## Acceptance Criteria

- [ ] `DIALECT_TAG_SYBASE` is `16` with no `vertebra-core` edits.
- [ ] `cargo test --lib broker::` passes with all four matrix rows.

[^mssql-broker]: `src/rs/vertebra-mssql/src/broker.rs` — Reference ShmLeaseTable and BrokerEngineBackend implementation.
[^db-broker-capsule]: `src/rs/vertebra-db/src/broker_capsule.rs` — Shared BrokerEngineBackend trait and RPC framing helpers.
[^core-broker]: `src/rs/vertebra-core/src/broker.rs` — BrokerError and ShmLeaseTable.
