---
type: Task
id: "ch05:t09"
chapter_id: ch05-duckdb-sqlite-bigquery-spanner-databricks
title: "Expose create_session option on native BigQuery cursors (#468)"
description: "Add create_session=False keyword option to SyncBigQueryClient.cursor, AsyncBigQueryClient.cursor, CursorQueryOptions, and _bigquery.pyi."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch05:t08"
read_set:
  - "src/rs/vertebra-bigquery/src/cursor.rs:181-208"
  - "src/rs/vertebra-bigquery/src/lib.rs:336-386"
  - "src/py/vertebra/_bigquery.pyi:185-205"
  - "src/py/vertebra/_bigquery.pyi:347-365"
files:
  - src/rs/vertebra-bigquery/src/cursor.rs
  - src/rs/vertebra-bigquery/src/lib.rs
  - src/py/vertebra/_bigquery.pyi
tests:
  - src/py/tests/unit/db/adapters/bigquery/test_cursor.py
estimated_loc: 110
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: bq-cursor-rs
    resource: repo:src/rs/vertebra-bigquery/src/cursor.rs::CursorQueryOptions
    title: "BigQuery native cursor options and query execution"
  - id: bq-lib-rs
    resource: repo:src/rs/vertebra-bigquery/src/lib.rs::SyncBigQueryClient
    title: "BigQuery PyO3 client cursor constructor"
tags:
  - bigquery
  - cursor
  - session
  - stub
completed_at: 2026-12-16T01:58:14Z
blocked_reason: null
---

# Task ch05:t09 — Expose create_session option on native BigQuery cursors (#468)

## Objective & Scope Boundary

Add `create_session: bool = False` to `CursorQueryOptions` (`cursor.rs`)[^bq-cursor-rs], `SyncBigQueryClient.cursor` and `AsyncBigQueryClient.cursor` (`lib.rs`)[^bq-lib-rs], and `src/py/vertebra/_bigquery.pyi`. Covers the native cursor layer of GitHub issue `#468` (Python driver and SQLSpec tenant session wiring are `ch05:t10`).

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/src/cursor.rs:181-208` (`CursorQueryOptions`, `to_query_options`)
- `src/rs/vertebra-bigquery/src/lib.rs:336-386` (`impl_bigquery_client_pymethods! cursor`)
- `src/py/vertebra/_bigquery.pyi:185-205` (`SyncBigQueryClient.cursor`) and `347-365` (`AsyncBigQueryClient.cursor`)

## Contracts & Edge Cases

- Store `pub(crate) create_session: bool` on `CursorQueryOptions` and pass it into `BigQueryQueryOptions.create_session` when no `session_id` is pinned on the cursor. Capture the created `session_id` from the response so later statements on that cursor reuse it without sending `createSession=true` again.
- Add `create_session=false` to `#[pyo3(signature = (...))]` on `cursor()` in `impl_bigquery_client_pymethods!` (`lib.rs`) and declare `create_session: bool = False` in `src/py/vertebra/_bigquery.pyi`.
- Reject combining both an explicit `session_id` and `create_session=True` cleanly (or document/validate conflict with `InterfaceError` / `InvalidArgument`).

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/bigquery/test_cursor.py` with sync and async tests using a local mock BigQuery HTTP server:
  - `client.cursor(create_session=True)` sends `createSession: true` on the first `execute()`, captures `sessionInfo.sessionId`, and reuses `sessionId` (with `createSession: false`) on subsequent statements on that cursor.

## Verification

```bash
make dev-ext EXT=bigquery && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-bigquery && uv run --no-sync mypy src/py/vertebra/_bigquery.pyi src/py/tests/unit/db/adapters/bigquery/test_cursor.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/bigquery/test_cursor.py -q --tb=short
```

## Acceptance Criteria

- Native `SyncBigQueryCursor` and `AsyncBigQueryCursor` support `create_session=True` and propagate `createSession` in BigQuery REST payloads.
- `make dev-ext EXT=bigquery`, `mypy`, and `test_cursor.py` pass with zero errors.
