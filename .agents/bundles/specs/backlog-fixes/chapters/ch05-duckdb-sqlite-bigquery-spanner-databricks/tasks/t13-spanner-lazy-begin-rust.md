---
type: Task
id: "ch05:t13"
chapter_id: ch05-duckdb-sqlite-bigquery-spanner-databricks
title: "Implement inline lazy_begin transactions in vertebra-spanner (#470)"
description: "Support deferred inline TransactionSelector::Begin on SpannerReadWriteTx and Sync/AsyncSpannerCursor when lazy_begin=True."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch05:t12"
read_set:
  - "src/rs/vertebra-spanner/src/rw_tx.rs:61-160"
  - "src/rs/vertebra-spanner/src/py_client.rs:196-215"
  - "src/rs/vertebra-spanner/src/py_client.rs:327-360"
  - "src/rs/vertebra-spanner/src/py_client.rs:650-678"
  - "src/rs/vertebra-spanner/src/py_client.rs:988-1022"
  - "src/rs/vertebra-spanner/src/cursor.rs:156-205"
files:
  - src/rs/vertebra-spanner/src/rw_tx.rs
  - src/rs/vertebra-spanner/src/cursor.rs
  - src/rs/vertebra-spanner/src/py_client.rs
tests:
  - src/py/tests/unit/db/adapters/spanner/test_cursor.py
estimated_loc: 210
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: spanner-rw-tx
    resource: repo:src/rs/vertebra-spanner/src/rw_tx.rs::SpannerReadWriteTx
    title: "Spanner interactive ReadWrite transaction handle"
  - id: spanner-py-client
    resource: repo:src/rs/vertebra-spanner/src/py_client.rs::build_spanner_cursor_options
    title: "Spanner PyO3 cursor options and client bindings"
tags:
  - spanner
  - lazy-begin
  - transactions
  - rust
completed_at: 2026-12-16T02:06:34Z
blocked_reason: null
---

# Task ch05:t13 — Implement inline lazy_begin transactions in vertebra-spanner (#470)

## Objective & Scope Boundary

Implement deferred inline `lazy_begin` transaction support inside `SpannerReadWriteTx` (`rw_tx.rs`)[^spanner-rw-tx], `SyncSpannerCursor`/`AsyncSpannerCursor` (`cursor.rs`), and `build_spanner_cursor_options` / client `cursor()` (`py_client.rs`)[^spanner-py-client] so `lazy_begin=True` sends `TransactionSelector::Begin` on the first statement without an extra `BeginTransaction` RPC. Covers the Rust layer of `#470`.

## Bounded Read Manifest

- `src/rs/vertebra-spanner/src/rw_tx.rs:61-160` (`TxLifecycleState`, `TxMutableState`, `SpannerReadWriteTx::begin`)
- `src/rs/vertebra-spanner/src/py_client.rs:196-215` (`build_spanner_cursor_options`), `327-360` (`cursor()`), and `650-678`, `988-1022` (`begin_read_write_transaction`)
- `src/rs/vertebra-spanner/src/cursor.rs:156-205` (`store_query_result` and cursor execution paths)

## Contracts & Edge Cases

- Add `SpannerReadWriteTx::new_lazy(client, options)` (deferring `BeginTransaction` until first statement execution, storing `Pending` state inside `TxMutableState`) and expose it to Python on both `SyncSpannerClient` and `AsyncSpannerClient`:
  - Add `lazy_begin: bool = False` to `SyncSpannerClient.begin_read_write_transaction(...)` and `AsyncSpannerClient.begin_read_write_transaction(...)` so callers using `begin()` or `transaction()` can opt into deferred begin with zero upfront `BeginTransaction` RPC.
  - Add a synchronous, zero-I/O `AsyncSpannerClient.lazy_read_write_transaction(transaction_tag=None, previous_transaction_id=None, exclude_txn_from_change_streams=False, max_commit_delay_ms=None) -> AsyncSpannerReadWriteTransaction` constructor so synchronous `AsyncSpannerDriver.cursor(lazy_begin=True)` (in `ch05:t14`) can register a lazy `AsyncSpannerReadWriteTransaction` on `self._active_transaction` without awaiting.
  - When `SyncSpannerClient.cursor(lazy_begin=True)` or `AsyncSpannerClient.cursor(lazy_begin=True)` is called directly, construct an internal `SpannerReadWriteTx::new_lazy(...)` backing the cursor (`CursorSource::ReadWriteTx`) so standalone native cursors also support `lazy_begin=True`.
- On the first `ExecuteSql`/`ExecuteBatchDml` while `transaction_id` is empty, emit `TransactionSelector::Begin(TransactionOptions { read_write: ... })`, capture the returned `metadata.transaction.id` and `precommit_token`, and reuse `transaction_id` on all subsequent statements.
- Handle `commit()` and `rollback()` cleanly if called on a `lazy_begin` transaction/cursor before any statement ran (no-op transition to `Committed`/`RolledBack` with zero network RPCs) and after statements ran (normal `Commit`/`Rollback` RPCs).
- Remove the `lazy_begin` rejection in `build_spanner_cursor_options` (`src/rs/vertebra-spanner/src/py_client.rs:204-209`) and reject combining non-strong `staleness` with `lazy_begin=True`.

## Test Matrix

- Add Rust `#[cfg(test)]` tests in `rw_tx.rs` and `cursor.rs` verifying:
  - `lazy_begin=True` issues zero `BeginTransaction` RPCs, sends inline `TransactionSelector.begin` on the first `ExecuteSql`, captures `transaction.id`, and reuses it on the second statement and `Commit`/`Rollback`.
  - `commit()`/`rollback()` with zero executed statements is a clean no-op.
- Extend `src/py/tests/unit/db/adapters/spanner/test_cursor.py` with sync/async `client.cursor(lazy_begin=True)` tests against a mock gRPC server.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-spanner && make dev-ext EXT=spanner && uv run --no-sync pytest src/py/tests/unit/db/adapters/spanner/test_cursor.py -q --tb=short
```

## Acceptance Criteria

- `lazy_begin=True` cursors defer transaction start to the first statement via inline `TransactionSelector.begin` with zero extra `BeginTransaction` RPCs.
- `cargo test -p vertebra-spanner`, `make dev-ext EXT=spanner`, and `test_cursor.py` pass cleanly.

## Notes & Discoveries

- `SpannerReadWriteTx` stores `session_name` and `transaction_id` in `Arc<OnceLock<...>>` and serializes `Pending -> Active` transitions via `pending_begin_lock: Arc<Mutex<()>>` so `transaction_id(&self) -> &[u8]` and `session_name(&self) -> &str` remain backwards-compatible across clones while keeping concurrent `Active` statements lock-free on `pending_begin_lock`.
- `commit(mutations)` on a `Pending` lazy transaction performs a zero-RPC transition to `Committed` (`commit_timestamp_micros=None`, `mutation_count=Some(0)`) when `mutations` is empty, and falls back to `CommitRequest.single_use_transaction` when `mutations` is non-empty without prior SQL statements.
- `mypy.stubtest vertebra._spanner` reports 3 expected missing/inconsistent entries (`SyncSpannerClient.begin_read_write_transaction(..., lazy_begin)`, `AsyncSpannerClient.begin_read_write_transaction(..., lazy_begin)`, and `AsyncSpannerClient.lazy_read_write_transaction(...)`) because `src/py/vertebra/_spanner.pyi` is owned by `ch05:t14`.
- `SpannerWireState._execute_streaming_sql` in `src/py/tests/unit/db/adapters/spanner/_doubles.py` does not emit `metadata.transaction` on `TransactionSelector.begin` (and `_begin_transaction` / `_rollback` do not record request lists); `test_cursor.py` wraps the handler locally so `_doubles.py` stays untouched.
- In `test_spanner_driver_on_native_cursor_matrix`, `driver.cursor(lazy_begin=True)` outside an active transaction now delegates to `client.cursor(lazy_begin=True)` and succeeds; the in-transaction `driver.cursor(lazy_begin=True)` check remains `NotSupportedError` until `ch05:t14`.
- Live Spanner emulator execution (`SPANNER_EMULATOR_HOST`) was not run; wire behavior was verified against in-process Rust HTTP/2 and Python gRPC mock servers.
