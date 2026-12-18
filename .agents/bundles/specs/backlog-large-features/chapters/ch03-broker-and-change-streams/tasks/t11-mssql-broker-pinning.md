---
type: Task
id: "ch03:t11"
chapter_id: ch03-broker-and-change-streams
title: "Implement per-lease pinned transactions in MssqlBrokerBackend (#417)"
description: "Replace single-session MssqlClient in MssqlBrokerBackend with a bounded MssqlSession pool and per-(pool_id, lease_slot) pinned transaction state with generation fencing."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-mssql/src/broker.rs:220-345"
  - "src/rs/vertebra-mssql/src/transport.rs:270-360"
  - "src/rs/vertebra-mssql/src/transport.rs:418-502"
  - "src/rs/vertebra-postgres/src/lib.rs:236-286"
  - "src/rs/vertebra-postgres/tests/broker_pinning_tests.rs:380-545"
files:
  - src/rs/vertebra-mssql/src/broker.rs
tests:
  - src/rs/vertebra-mssql/tests/broker_pinning_tests.rs
estimated_loc: 230
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: deeff846a
sources:
  - id: mssql-broker
    resource: "repo:src/rs/vertebra-mssql/src/broker.rs::MssqlBrokerBackend"
    title: "SQL Server broker backend"
  - id: mssql-transport
    resource: "repo:src/rs/vertebra-mssql/src/transport.rs::MssqlSession"
    title: "SQL Server TDS 7.4 session"
tags:
  - mssql
  - broker
  - transactions
  - issue-417
completed_at: 2026-12-17T19:24:28Z
blocked_reason: null
---

# Task ch03:t11 — Implement per-lease pinned transactions in MssqlBrokerBackend (#417)

## Objective & Scope Boundary

Replace single-session `MssqlClient` pooling in `MssqlBrokerBackend` [^mssql-broker] with a bounded multi-session `MssqlSession` pool [^mssql-transport] and per-`(pool_id, lease_slot)` pinned transactions with `lease_generation` fencing for GitHub issue `#417`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/broker.rs:220-345` (`MssqlBrokerBackend::open_pool`, `execute`, `close_pool`)
- `src/rs/vertebra-mssql/src/transport.rs:270-360` (`MssqlSession::execute_dml`, `execute_query`)
- `src/rs/vertebra-mssql/src/transport.rs:418-502` (`begin_transaction`, `commit_transaction`, `rollback_transaction`, `save_transaction`, `rollback_to_savepoint`)
- `src/rs/vertebra-postgres/src/lib.rs:236-286` (`PinnedSlotState` contract)
- `src/rs/vertebra-postgres/tests/broker_pinning_tests.rs:380-545` (lifecycle and fencing contract)

## Symbol & Signature Contracts

1. **Bounded Multi-Session Pool (`src/rs/vertebra-mssql/src/broker.rs`)**:
   - Define an internal `MssqlBrokerPool { config: MssqlClientConfig, idle: tokio::sync::Mutex<VecDeque<MssqlSession>>, permits: Arc<tokio::sync::Semaphore>, closed: AtomicBool, active_cancel: StdMutex<Option<MssqlCancelHandle>> }` holding up to `max_size` concurrent `MssqlSession`s.
   - Implement `acquire_session(&self) -> Result<MssqlSession, MssqlError>` (acquiring a permit, popping a healthy non-broken idle session or connecting via `MssqlSession::connect(&self.config).await`), `release_session(&self, sess: MssqlSession)` (pushing back if healthy and `!in_transaction()` and `!closed`, else closing, and releasing the permit), and `close(&self)` (closing idle sessions).
   - Switch `MssqlBrokerBackend.pools` to `BrokerPoolRegistry<MssqlBrokerPool>` and add `pinned: Arc<StdMutex<HashMap<(u64, u32), PinnedSlotState>>>` holding `(u64, MssqlSession)` so `#[derive(Clone)]` on `MssqlBrokerBackend` remains valid and clones share pinned transaction state.
2. **DBRPC Pinning & Fencing (`MssqlBrokerBackend::execute`)**:
   - **`DbRpcOp::Begin`**: Reject `lease_generation == 0`, acquire a `MssqlSession`, call `sess.begin_transaction(None).await`, and pin under `(pool_id, lease_slot)`.
   - **`DbRpcOp::Execute`**: Use the pinned `MssqlSession` when `lease_generation` matches an active pin (evicting and rolling back any stale lower-generation pin on higher-generation calls); otherwise acquire a separate `MssqlSession` from `MssqlBrokerPool` and release it after the query/DML completes.
   - **`DbRpcOp::Savepoint` & `DbRpcOp::Rollback(Some(sp))`**: Run `save_transaction` / `rollback_to_savepoint` on the matching pinned `MssqlSession`; fail when idle.
   - **`DbRpcOp::Commit` & `DbRpcOp::Rollback(None)`**: Take the pinned `MssqlSession`, run `commit_transaction` / `rollback_transaction`, and return (or discard if broken) to `MssqlBrokerPool`. Idle `Rollback(None)` succeeds idempotently; idle `Commit` errors cleanly.
   - **`close_pool(pool_id)`**: Drain and roll back all pinned `MssqlSession`s for `pool_id` before closing idle sessions.

## Edge Cases & Error Semantics

- **Broken Session Eviction**: If `sess.is_broken()` becomes `true` during a pinned operation or rollback, drop the broken session rather than returning it to `MssqlBrokerPool::idle` so subsequent workers get a clean TDS session.
- **Permit Leak Prevention**: Wrap permit + session ownership in a `PooledMssqlGuard` so `OwnedSemaphorePermit` is never leaked if `Begin` or `close_pool` errors.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-mssql/tests/broker_pinning_tests.rs`**:
  - Start a loopback mock TDS 7.4 server assigning distinct connection IDs per accepted socket.
  - Verify two interleaved workers on `(slot=0, gen=1)` and `(slot=1, gen=1)` with `max_size = 4` pin distinct TDS sessions, unleased `(0, 0)` runs on an independent session, stale generation is rejected, bumped generation `Rollback` rolls back expired leases, and `close_pool` drains active pins.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mssql --test broker_pinning_tests
```

## Acceptance Criteria

- `MssqlBrokerBackend` supports concurrent per-lease pinned transactions across `max_size > 1` TDS sessions and rolls back expired leases.
- `broker_pinning_tests` passes with zero errors.

## Notes & Discoveries

- `MssqlSession` already exposes `pub async` query, DML, and transaction methods in `transport.rs`, so `MssqlBrokerBackend` requires zero changes outside `broker.rs`.
