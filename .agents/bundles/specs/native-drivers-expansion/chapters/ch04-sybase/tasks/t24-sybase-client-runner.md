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
  - "src/rs/vertebra-sybase/src/exec.rs::execute_dynamic_streaming"
  - "src/rs/vertebra-sybase/src/arrow_export.rs::SybaseArrowStreamExporter"
  - "src/rs/vertebra-db/src/lease_guard.rs:1-40"
files:
  - src/rs/vertebra-sybase/src/client.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/client.rs
estimated_loc: 300
plan_revision: 4
plan_commit: a75234db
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
updated_at: "2026-12-06T03:45:00Z"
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
- `src/rs/vertebra-sybase/src/exec.rs::execute_dynamic_streaming`
- `src/rs/vertebra-sybase/src/arrow_export.rs::SybaseArrowStreamExporter`
- `src/rs/vertebra-db/src/lease_guard.rs:1-40`

## Contracts & Edge Cases

- `pub struct SybaseClient { config, session: AsyncMutex<Option<SybaseSession>>, cache: AsyncMutex<PreparedStmtCache>, cancel: Arc<SybaseCancelState>, closed: AtomicBool, in_transaction: AtomicBool, lease: LeaseSlot }` (using the hoisted `LeaseSlot` from `vertebra-db` `pyo3` feature, or `std::sync::Mutex<Option<LeaseGuard>>` locked via `.unwrap_or_else(PoisonError::into_inner)` per PA-22; every `std::sync::Mutex` in `client.rs` recovers from poison with `.unwrap_or_else(PoisonError::into_inner)` or `vertebra_db::py_cursor::lock_state`). `SybaseClient` is single-session and carries no unused `pool_size` or `max_overflow` settings.
- `new(config)` validates without dialing; `connect()` dials when there is no session or the session is broken and clears the cache on reconnect; `ping()` runs `SELECT 1`; `close()` marks closed, deallocates cached ids on a healthy session, drops the session, and releases the lease; `Drop` releases the lease.
- `execute_statement(sql, params) -> Result<SybaseQueryResult, SybaseError>`: closed clients return `SybaseError::config("Sybase client is closed")`; no params use `execute_language`; params use the cache (prepare on miss, deallocate evicted ids, deallocate at once when capacity is `0`) then `execute_dynamic`; a broken session outside a transaction is dropped so the next call reconnects; `in_transaction` syncs from the session.
- `execute_dynamic_streaming(sql, params, on_schema, on_row)` resolves or prepares the statement through the prepared cache (handling eviction/zero-capacity deallocation identically to `execute_statement`) and invokes `SybaseSession::execute_dynamic_streaming` so parameterized queries feed `decode_row` directly into callbacks without buffering a full `SybaseQueryResult`.
- `execute_many(sql, param_sets) -> i64` prepares once and sums affected rows.
- `select_to_arrow(sql, params) -> Result<ShmArrowBatchPart, SybaseError>` and `stream_arrow_batches(sql, params, batch_size) -> Result<ShmArrowBatchPart, SybaseError>`: both parameterless (`execute_language_streaming`) and parameterized (`execute_dynamic_streaming`) Arrow queries stream rows directly from `decode_row` into `SybaseArrowStreamExporter` (`ShmArrowStreamWriter`), never buffering a full `SybaseQueryResult` and never pre-allocating `Vec<ShmArrowBatchPart>`.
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
| Parameterized Arrow stream | `stream_arrow_batches("SELECT ?", params, 2)` | Streams via `execute_dynamic_streaming` into `ShmArrowStreamWriter` without full buffering |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib client:: --quiet
```

## Acceptance Criteria

- [ ] Cursors and single-call methods share `execute_statement`; both language and dynamic Arrow queries stream into `ShmArrowStreamWriter` via `execute_language_streaming` and `execute_dynamic_streaming`.
- [ ] `close()` and `Drop` release the attached lease, and every `std::sync::Mutex` lock recovers via `.unwrap_or_else(PoisonError::into_inner)` or `vertebra_db::py_cursor::lock_state`.
- [ ] `cargo test --lib client::` passes with all seven matrix rows.

[^mssql-client]: `src/rs/vertebra-mssql/src/client.rs` — Reference client lifecycle and async mutex guard.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native PEP 249 cursors and connection-scoped leases.
