---
type: Task
id: "ch03-db2:t09"
chapter_id: ch03-db2
title: "Implement shared statement runner over Db2RowReader"
description: "Build the single Db2StatementRunner bridging direct/prepared SQL, streaming Db2RowReader, single-call outcomes, LOBs, and Arrow SHM."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t05"
  - "ch03-db2:t07"
read_set:
  - "src/rs/vertebra-mssql/src/cursor.rs:1-80"
  - "src/rs/vertebra-db/src/py_cursor.rs:1-60"
files:
  - src/rs/vertebra-db2/src/runner.rs
tests: []
estimated_loc: 245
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
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Single shared statement runner requirement"
  - id: crate-justybase-db2
    resource: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
    title: "Streaming Db2RowReader bypassing 32 MiB cap"
tags:
  - db2
  - rust
  - runner
  - streaming
---

# Implement shared statement runner over `Db2RowReader`

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/runner.rs` as the single SQL execution path shared by `SyncDb2Cursor`, `AsyncDb2Cursor`, and all single-call client/pool methods (`fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`, `select_to_arrow`, `stream_arrow_batches`, `stream_lob`) per ADR-006 [^adr-006]. Route every row-producing statement through `justybase-db2`'s streaming `Db2RowReader` so no path hits the upstream `32 MiB` materialized result cap [^crate-justybase-db2]. Include inline `#[cfg(test)] mod tests`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/cursor.rs:1-80`
- `src/rs/vertebra-db/src/py_cursor.rs:1-60`

## Symbol & Signature Contracts

```rust
#[derive(Clone, Debug)]
pub struct Db2StatementOutcome {
    pub columns: Vec<Db2ColumnMeta>,
    pub rows: Vec<Vec<Db2CellValue>>,
    pub rowcount: i64,
    pub lastrowid: Option<i64>,
    pub has_result_set: bool,
}

pub struct UpstreamRowReaderAdapter<'a> {
    columns: Vec<Db2ColumnMeta>,
    /* wraps streaming justybase_db2::Db2RowReader */
}

impl Db2RowStream for UpstreamRowReaderAdapter<'_> { /* ... */ }

pub struct Db2StatementRunner;

impl Db2StatementRunner {
    pub async fn run_statement(
        session: &mut Db2Session,
        sql: &str,
        params: &[Db2Param],
        lazy_begin: bool,
    ) -> Result<Db2StatementOutcome, Db2Error>;

    pub async fn run_dml(
        session: &mut Db2Session,
        sql: &str,
        params: &[Db2Param],
        lazy_begin: bool,
    ) -> Result<(i64, Option<i64>), Db2Error>;

    pub async fn run_many(
        session: &mut Db2Session,
        sql: &str,
        param_sets: &[Vec<Db2Param>],
        lazy_begin: bool,
    ) -> Result<i64, Db2Error>;

    pub async fn run_to_arrow_shm(
        session: &mut Db2Session,
        sql: &str,
        params: &[Db2Param],
        chunk_rows: usize,
    ) -> Result<ShmArrowBatchPart, Db2Error>;

    pub async fn run_to_arrow_shm_batches(
        session: &mut Db2Session,
        sql: &str,
        params: &[Db2Param],
        chunk_rows: usize,
    ) -> Result<Vec<ShmArrowBatchPart>, Db2Error>;

    pub async fn open_lob_stream(
        session: &mut Db2Session,
        sql: &str,
        params: &[Db2Param],
        column_index: usize,
    ) -> Result<Box<dyn Db2LobChunkSource>, Db2Error>;
}
```

- **Shared validation helper:** Every entry point runs `validate_and_plan(session, sql, params)`:
  - Rejects empty/whitespace SQL or embedded NUL bytes with `Db2Error::programming`.
  - Checks `count_qmark_placeholders(sql) == params.len()` (recording the entry in `session.plan_cache`), raising `Db2Error::programming` on arity mismatch.
  - When `lazy_begin` is true and `session.in_transaction` is false, opens a transaction before sending SQL.
- **Direct vs. prepared streaming path:** Route empty `params` through `justybase_db2::Db2Session::query_stream` (or `query_stream_with_options`), and non-empty `params` through `query_stream_with_params` / `query_prepared_stream` (`Db2RowReader<'a>` using `next_ref()` / `next()`), keeping streaming active even inside transactions via `set_auto_commit(false)`.
- **Progressive LOB lifetime bridge:** `justybase_db2::Db2LobReader<'reader, 'session>` mutably borrows both `Db2RowReader<'session>` and `Db2Session`. Move the checked-out session into a spawned Tokio producer task that pumps `reader.next_chunk().await` frames over a bounded `tokio::sync::mpsc::channel` to `SyncDb2LobReader` / `AsyncDb2LobReader`. Return the session on EOF or close without `unsafe` lifetime erasure.
- **Timeout + DRDA interrupt:** Wrap upstream execution in `tokio::time::timeout(Duration::from_millis(session.config.query_timeout_ms), ...)`; on timeout, fire `session.cancel_handle.cancel()` and return `Db2Error::cancelled("query timed out and DRDA interrupt sent")`.
- **Single-call scalar helper:** `extract_first_scalar(outcome: Db2StatementOutcome) -> Result<Db2CellValue, Db2Error>` returns `Db2Error::not_found` when `outcome.rows` is empty.
- Derive `columns`, `rowcount` (`-1` when result set present without server row count, or `>= 0` for DML), and `lastrowid` strictly from the DRDA reply, never by regex-scanning SQL text [^adr-006].

## Edge Cases & Error Semantics

- **Zero-row `SELECT`:** `has_result_set = true`, `columns` preserved, `rows = []`, `run_to_arrow_shm` produces an empty IPC stream with full column schema.
- **`run_many` with empty `param_sets`:** returns `Ok(0)` without issuing a network round trip.
- **`open_lob_stream` bounds check:** returns `Db2Error::not_found` on empty result, `Db2Error::programming` when `column_index >= columns.len()`, and `Db2Error::data` if the cell is `NULL` or non-LOB.
- **Transport failure mid-query:** marks `session.broken = true` so `PooledDb2Session` discards the socket instead of poisoning the pool.
- **Forbidden full-buffer helper:** Do not call any `query_all` / materialized result API on `justybase-db2`.

## Public-Seam Test Blueprint

Add inline `#[cfg(test)] mod tests` (driving `validate_and_plan`, `extract_first_scalar`, timeout/cancel behavior, and Arrow streaming via a test stream):
- `test_validate_and_plan_rejects_empty_nul_and_param_mismatch`.
- `test_validate_and_plan_caches_qmark_count`.
- `test_extract_first_scalar_returns_value_or_not_found`.
- `test_run_many_empty_sets_returns_zero`.
- `test_timeout_triggers_cancel_handle_and_returns_query_cancelled`.
- `test_zero_row_outcome_retains_columns_and_sets_has_result_set`.

## Verification

Run targeted Rust tests once `t13` wires `src/lib.rs`:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 runner::tests --quiet
```

## Acceptance Criteria

- Exactly one statement runner module exists; neither cursors nor single-call methods duplicate bind validation, plan caching, or row reading.
- Query results flow exclusively through `Db2RowReader` streaming.
- Query timeout triggers `Db2CancelHandle::cancel()` and returns `QueryCancelled`.

## Notes & Discoveries

- Verified against `justybase-db2` `0.1.0-alpha.3`: use `Db2Session::query_stream*` / `query_prepared_stream*` returning `Db2RowReader<'a>` and `Db2RowReader::open_lob(&lob)` returning `Db2LobReader<'reader, 'session>`. Never use `Db2Session::query*` or `Db2Transaction::query*`, which enforce `MAX_MATERIALIZED_RESULT_BYTES = 32 * 1024 * 1024`.

[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Single statement runner and reply-derived cursor metadata.
[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
