---
type: Task
id: "ch03:t16"
chapter_id: ch03-broker-and-change-streams
title: "Implement per-lease pinned transactions in SybaseBrokerBackend (#417)"
description: "Replace single-session SybaseClient in SybaseBrokerBackend with a bounded SybaseSession pool and per-(pool_id, lease_slot) pinned transaction state with generation fencing."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-sybase/src/broker.rs:218-347"
  - "src/rs/vertebra-sybase/src/session.rs:270-385"
  - "src/rs/vertebra-sybase/src/exec.rs:370-430"
  - "src/rs/vertebra-postgres/src/lib.rs:236-286"
  - "src/rs/vertebra-postgres/tests/broker_pinning_tests.rs:380-545"
files:
  - src/rs/vertebra-sybase/src/session.rs
  - src/rs/vertebra-sybase/src/broker.rs
tests:
  - src/rs/vertebra-sybase/tests/broker_pinning_tests.rs
estimated_loc: 230
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: deeff846a
sources:
  - id: sybase-broker
    resource: "repo:src/rs/vertebra-sybase/src/broker.rs::SybaseBrokerBackend"
    title: "Sybase broker backend"
  - id: sybase-session
    resource: "repo:src/rs/vertebra-sybase/src/session.rs::SybaseSession"
    title: "Sybase TDS session"
tags:
  - sybase
  - broker
  - transactions
  - issue-417
completed_at: 2026-12-17T17:58:27Z
blocked_reason: null
---

# Task ch03:t16 — Implement per-lease pinned transactions in SybaseBrokerBackend (#417)

## Objective & Scope Boundary

Replace single-session `SybaseClient` pooling in `SybaseBrokerBackend` [^sybase-broker] with a bounded multi-session `SybaseSession` pool [^sybase-session] and per-`(pool_id, lease_slot)` pinned transactions with `lease_generation` fencing for GitHub issue `#417`.

## Bounded Read Manifest

- `src/rs/vertebra-sybase/src/broker.rs:218-347` (`SybaseBrokerBackend` `BrokerPoolBackend` impl)
- `src/rs/vertebra-sybase/src/session.rs:270-385` (`SybaseSession::connect`, `is_broken`, `in_transaction`)
- `src/rs/vertebra-sybase/src/exec.rs:370-430` (`begin`, `commit`, `rollback`, `savepoint`, `rollback_to_savepoint`)
- `src/rs/vertebra-postgres/src/lib.rs:236-286` (`PinnedSlotState` reference layout)
- `src/rs/vertebra-postgres/tests/broker_pinning_tests.rs:380-545` (lifecycle and fencing contract)

## Symbol & Signature Contracts

1. **`src/rs/vertebra-sybase/src/session.rs`**:
   - Add `pub(crate) async fn close(mut self)` on `SybaseSession` shutting down the underlying TCP/TLS stream cleanly (if not already present).
2. **`src/rs/vertebra-sybase/src/broker.rs`**:
   - Define an internal `SybaseBrokerPool { config: SybaseClientConfig, cancel: Arc<SybaseCancelState>, idle: tokio::sync::Mutex<VecDeque<SybaseSession>>, permits: Arc<tokio::sync::Semaphore>, closed: AtomicBool }` managing up to `max_size` concurrent `SybaseSession`s via `SybaseSession::connect(&config, Arc::clone(&cancel))`.
   - Switch `SybaseBrokerBackend.pools` to `BrokerPoolRegistry<SybaseBrokerPool>` and add `pinned: Arc<StdMutex<HashMap<(u64, u32), PinnedSlotState>>>` holding `(lease_generation, SybaseSession)` so `#[derive(Clone)]` on `SybaseBrokerBackend` remains valid and clones share pinned transaction state.
   - **`DbRpcOp::Begin`**: Reject `lease_generation == 0`, acquire a `SybaseSession`, run `sess.begin(None).await`, and pin under `(pool_id, lease_slot)`.
   - **`DbRpcOp::Execute`**: Run on the pinned `SybaseSession` when `lease_generation` matches an active pin (rejecting stale generations and evicting stale lower-generation entries on higher generation); otherwise acquire and release a separate `SybaseSession` from `SybaseBrokerPool`.
   - **`DbRpcOp::Savepoint` & `DbRpcOp::Rollback(Some(sp))`**: Run `savepoint` / `rollback_to_savepoint` on the matching pinned `SybaseSession`; fail when idle.
   - **`DbRpcOp::Commit` & `DbRpcOp::Rollback(None)`**: Take the pinned `SybaseSession`, run `commit` / `rollback`, and return (or close if `is_broken()`) to `SybaseBrokerPool`. Idle `Rollback(None)` succeeds idempotently; idle `Commit` errors.
   - **`close_pool(pool_id)`**: Drain and roll back all pinned `SybaseSession`s for `pool_id` before closing idle sessions.

## Edge Cases & Error Semantics

- **Broken Session Eviction**: If `sess.is_broken()` is `true` or `in_transaction()` remains `true` after failed rollback, close and drop that `SybaseSession` instead of returning it to `idle`.
- **Savepoint Cleanup**: `SybaseSession::savepoint` / `rollback_to_savepoint` stay confined to the pinned slot's `SybaseSession`.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-sybase/tests/broker_pinning_tests.rs`**:
  - Spin up a loopback mock Sybase TDS server assigning distinct connection IDs per accepted socket.
  - Verify interleaved `(slot=0, gen=1)` and `(slot=1, gen=1)` transactions with `max_size = 4` pin distinct TDS sessions, unleased `(0, 0)` runs on a separate session, stale generation is rejected, bumped generation `Rollback` rolls back expired leases, and `close_pool` drains active pins.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --test broker_pinning_tests
```

## Acceptance Criteria

- `SybaseBrokerBackend` supports concurrent per-lease pinned transactions across `max_size > 1` TDS sessions and rolls back expired leases.
- `broker_pinning_tests` passes with zero errors.

## Notes & Discoveries

- `SybaseSession` already exposes `pub async` query and transaction methods in `exec.rs`, keeping `SybaseBrokerBackend` self-contained inside `vertebra-sybase`.
- Switched `SybaseBrokerPool` to manage `SybaseSession` instances directly (`OwnedSemaphorePermit` stays held inside `PooledSybaseSession` across pinned transactions so `max_size` covers both pinned and unpinned sessions).
- Parameterized `DbRpcOp::Execute` runs `prepare_dynamic` / `execute_dynamic` / `dealloc_dynamic` per call on `SybaseSession` rather than maintaining a per-session `PreparedStmtCache`; verified against loopback mock TDS (`broker_pinning_tests`), not live SAP ASE.
- `make lint` (workspace-wide `_lint-fix`) was not run to avoid touching crates concurrently edited by parallel `ch03` workers; crate-scoped `cargo fmt --check`, `cargo clippy -p vertebra-sybase --all-targets -- -D warnings`, `make dev-ext EXT=sybase`, `mypy.stubtest vertebra._sybase`, and `vertebra-sybase` tests all ran and passed.
