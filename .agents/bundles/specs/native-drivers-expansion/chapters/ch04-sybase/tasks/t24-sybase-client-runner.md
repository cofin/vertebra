---
type: Task
id: "ch04-sybase:t24"
chapter_id: ch04-sybase
title: "Implement SybaseClient with the shared statement runner"
description: "Create client.rs wrapping SybaseSession with one execute_statement runner, the prepared cache, Arrow export, transactions, cancel, and lease handling."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t21"
  - "ch04-sybase:t22"
  - "ch04-sybase:t23"
read_set:
  - "src/rs/vertebra-mssql/src/client.rs:1-120"
  - "src/rs/vertebra-sybase/src/exec.rs::execute_dynamic"
  - "src/rs/vertebra-db/src/lease_guard.rs:1-40"
files:
  - src/rs/vertebra-sybase/src/client.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/client.rs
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
  - id: mssql-client
    resource: src/rs/vertebra-mssql/src/client.rs
    title: "Reference client lifecycle and async mutex guard"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native PEP 249 cursors and connection-scoped leases"
tags:
  - sybase
  - rust
  - client
---

# Implement SybaseClient with the shared statement runner

## Objective & Scope Boundary

Provide the single statement runner shared by cursors and single-call methods. Add `mod client;` to `lib.rs`. [^mssql-client] [^adr-006]

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/client.rs:1-120`
- `src/rs/vertebra-sybase/src/exec.rs::execute_dynamic`
- `src/rs/vertebra-db/src/lease_guard.rs:1-40`

## Contracts & Edge Cases

- `pub struct SybaseClient { config, session: AsyncMutex<Option<SybaseSession>>, cache: AsyncMutex<PreparedStmtCache>, cancel: Arc<SybaseCancelState>, closed: AtomicBool, in_transaction: AtomicBool, lease_guard: Mutex<Option<LeaseGuard>> }`.
- `new(config)` validates without dialing; `connect()` dials when there is no session or the session is broken and clears the cache on reconnect; `ping()` runs `SELECT 1`; `close()` marks closed, deallocates cached ids on a healthy session, drops the session, and releases the lease; `Drop` releases the lease.
- `execute_statement(sql, params) -> Result<SybaseQueryResult, SybaseError>`: closed clients return `SybaseError::config("Sybase client is closed")`; no params use `execute_language`; params use the cache (prepare on miss, deallocate evicted ids, deallocate at once when capacity is `0`) then `execute_dynamic`; a broken session outside a transaction is dropped so the next call reconnects; `in_transaction` syncs from the session.
- `execute_many(sql, param_sets) -> i64` prepares once and sums affected rows.
- `select_to_arrow(sql, params) -> ShmArrowBatchPart` and `stream_arrow_batches(sql, params, batch_size) -> Vec<ShmArrowBatchPart>`; parameterless batches stream through `execute_language_streaming`.
- `use_database(database)` runs `USE` and clears the cache because dynamic statements are database-scoped.
- `begin`, `commit`, `rollback`, `savepoint`, `rollback_to_savepoint`, `cancel()` (`cancel.trigger()`), `attach_lease`, `release_lease`, and `for_database_config(database)` (delegates to `with_database`).

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Closed client | `execute_statement` after `close()` | `Err(Interface)` |
| No params | `execute_statement("SELECT 1", &[])` | Peer receives `TDS_LANGUAGE`, no `TDS_DYNAMIC` |
| Cached reuse | Same SQL twice with params | One prepare, two executes |
| Eviction dealloc | Capacity 1, two SQL texts | Prepare, exec, dealloc, prepare, exec |
| `use_database` | After a cached statement | Cache cleared |
| `for_database_config` | `"analytics"` | Config targets `analytics` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib client:: --quiet
```

## Acceptance Criteria

- [ ] Cursors and single-call methods share `execute_statement`.
- [ ] `close()` and `Drop` release the attached `LeaseGuard`.
- [ ] `cargo test --lib client::` passes with all six matrix rows.

[^mssql-client]: `src/rs/vertebra-mssql/src/client.rs` — Reference client lifecycle and async mutex guard.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native PEP 249 cursors and connection-scoped leases.
