---
type: Task
id: "ch04-sybase:t12"
chapter_id: ch04-sybase
title: "Implement SybaseClient shared statement runner and prepared cache"
description: "Create client.rs wrapping SybaseSession with one shared execute_statement runner, bounded LRU TDS_DYNAMIC cache, Arrow export, and LeaseGuard support."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t10"
  - "ch04-sybase:t11"
read_set:
  - "src/rs/vertebra-mssql/src/client.rs:1-100"
  - "src/rs/vertebra-db/src/py_cursor.rs:14-60"
  - "src/rs/vertebra-sybase/src/transport.rs:1-70"
files:
  - src/rs/vertebra-sybase/src/client.rs
tests:
  - src/rs/vertebra-sybase/src/client.rs
estimated_loc: 230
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
  - id: mssql-client
    resource: src/rs/vertebra-mssql/src/client.rs
    title: "Reference single-client connection lifecycle and async mutex guard"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Shared statement runner and connection-scoped lease invariant"
tags:
  - sybase
  - rust
  - client
  - cache
---

# Implement `SybaseClient` shared statement runner and prepared cache

## Objective & Scope Boundary

Implement `src/rs/vertebra-sybase/src/client.rs` providing the single shared statement runner (`execute_statement`) used by both PEP 249 cursors and single-call methods (`fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`), a bounded LRU `TDS_DYNAMIC` statement cache, streaming Arrow export, and `use_database`. Include inline `#[cfg(test)] mod tests`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/client.rs:1-100`
- `src/rs/vertebra-db/src/py_cursor.rs:14-60`
- `src/rs/vertebra-sybase/src/transport.rs:1-70`

## Contracts & Edge Cases

- `pub struct PreparedStmtCache`: bounded LRU keyed by SQL text (`Box<str>`) storing generated statement IDs (`vtb_d1`, `vtb_d2`, ...; max 30 chars for ASE identifier limit). `insert` returns any evicted statement ID so `SybaseClient` sends `TDS_DYN_DEALLOC` cleanly. Capacity `0` disables caching and deallocates immediately after execution.
- `pub struct SybaseClient`:
  - `config: SybaseClientConfig`
  - `session: AsyncMutex<Option<SybaseSession>>`
  - `prepared_cache: AsyncMutex<PreparedStmtCache>`
  - `cancel_state: Arc<SybaseCancelState>`
  - `closed: AtomicBool`
  - `in_transaction: AtomicBool`
  - `lease_guard: Mutex<Option<LeaseGuard>>`
- Core lifecycle methods:
  - `new(config: SybaseClientConfig) -> Result<Self, SybaseError>` validates config lazily without dialing.
  - `connect(&self) -> Result<(), SybaseError>` dials if disconnected or previous session is `broken`, resetting `prepared_cache` on reconnect.
  - `ping(&self) -> Result<bool, SybaseError>` runs `SELECT 1`.
  - `close(&self) -> Result<(), SybaseError>` sets `closed = true`, best-effort deallocates cached statements if session is healthy, drops the session, and releases `lease_guard`.
  - `attach_lease(&self, guard: LeaseGuard)` / `release_lease(&self)` manage the connection-scoped broker lease (`Drop` on `SybaseClient` also releases it).
- Single shared statement runner:
  - `execute_statement(&self, sql: &str, params: &[SybaseParam]) -> Result<SybaseQueryResult, SybaseError>`:
    - Reject when `self.closed` is `true` with `SybaseError::config("Sybase client is closed")`.
    - When `params.is_empty()`, execute directly via `session.execute_language(sql)` without `TDS_DYNAMIC` overhead.
    - When `!params.is_empty()`, look up `sql` in `prepared_cache`; on miss call `session.prepare_dynamic(&id, sql)` and deallocate any evicted ID; run `session.execute_dynamic(&id, params)`. If caching is disabled (`capacity == 0`), deallocate immediately after execution.
    - Drop session if `session.is_broken()` after failure so the next call reconnects cleanly (when not inside an explicit transaction).
    - Sync `self.in_transaction` from `session.in_transaction()`.
  - `execute_many(&self, sql: &str, param_sets: &[Vec<SybaseParam>]) -> Result<i64, SybaseError>` prepares once when non-empty and sums affected rows.
  - `select_to_arrow(&self, sql: &str, params: &[SybaseParam]) -> Result<ShmArrowBatchPart, SybaseError>` runs `execute_statement` (preserving zero-row schema) and writes a single `VTBARROW` SHM region.
  - `stream_arrow_batches(&self, sql: &str, params: &[SybaseParam], batch_size: usize) -> Result<Vec<ShmArrowBatchPart>, SybaseError>` chunks rows (or streams row-by-row for zero-param language batches via `execute_language_streaming`) into `ShmArrowBatchPart` entries; preserves explicit schema on zero rows.
  - `use_database(&self, database: &str) -> Result<(), SybaseError>` validates identifier, executes `USE [<database>]`, and clears `prepared_cache` because dynamic statements are database-scoped in ASE.
  - `begin(isolation)`, `commit()`, `rollback()`, `savepoint(name)`, `rollback_to_savepoint(name)`, and `cancel()` (`cancel_state.trigger()`).
  - `for_database_config(&self, database: &str) -> Result<SybaseClientConfig, SybaseError>` delegates to `self.config.with_database(database)`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Cache LRU eviction | Capacity `2`, insert 3 distinct SQL strings | Evicts oldest statement ID (`vtb_d1`) |
| Cache hit promotion | Capacity `2`, insert A, B, touch A, insert C | Evicts B, retains A and C |
| Zero capacity cache | Capacity `0` | Always misses and returns ID for immediate dealloc |
| ASE ID length | 10,000th prepared statement | `"vtb_d10000"` (`<= 30` ASCII bytes) |
| Closed client call | `execute_statement` after `close()` | `Err(InterfaceError)` |
| `for_database_config` | `client.for_database_config("analytics")` | Cloned config targeting `"analytics"` |

## Verification

Check Rust 2024 formatting. Compiled client cache and lifecycle tests run in `t15`.

```bash
rustfmt --edition 2024 --check src/rs/vertebra-sybase/src/client.rs
```

## Acceptance Criteria

- [ ] Both cursors and single-call methods can share `SybaseClient::execute_statement` with zero duplicate decode logic.
- [ ] Zero-parameter batches run via `TDS_LANGUAGE`; parameterized statements reuse cached `TDS_DYNAMIC` IDs.
- [ ] Evicted statement IDs and `use_database` switches clear stale prepared handles.
- [ ] `close()` and `Drop` release the attached `LeaseGuard`.
