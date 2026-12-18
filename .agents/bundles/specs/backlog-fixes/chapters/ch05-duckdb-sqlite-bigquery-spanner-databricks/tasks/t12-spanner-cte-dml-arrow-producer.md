---
type: Task
id: "ch05:t12"
chapter_id: ch05-duckdb-sqlite-bigquery-spanner-databricks
title: "Classify Spanner WITH CTE DML and await Arrow producer errors (#541)"
description: "Classify Spanner WITH ... INSERT/UPDATE/DELETE statements as StatementKind::Dml in cursor.rs and await/propagate Arrow producer task errors in client.rs."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-spanner/src/cursor.rs:82-154"
  - "src/rs/vertebra-spanner/src/client.rs:1006-1042"
files:
  - src/rs/vertebra-spanner/src/cursor.rs
  - src/rs/vertebra-spanner/src/client.rs
tests:
  - src/py/tests/unit/db/adapters/spanner/test_cursor.py
estimated_loc: 110
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: spanner-cursor
    resource: repo:src/rs/vertebra-spanner/src/cursor.rs::classify_statement_uncached
    title: "Spanner SQL statement classification"
  - id: spanner-client
    resource: repo:src/rs/vertebra-spanner/src/client.rs::SpannerClient.load_from_arrow
    title: "Spanner Arrow C Data Interface streaming loader"
tags:
  - spanner
  - cte
  - arrow
  - rust
completed_at: 2026-12-16T01:54:24Z
blocked_reason: null
---

# Task ch05:t12 — Classify Spanner WITH CTE DML and await Arrow producer errors (#541)

## Objective & Scope Boundary

Fix the Spanner bugs in GitHub issue `#541`: classify `WITH ... INSERT/UPDATE/DELETE` CTE statements as `StatementKind::Dml` in `vertebra-spanner/src/cursor.rs`[^spanner-cursor] and await/propagate Arrow producer task errors instead of discarding `producer.await` in `vertebra-spanner/src/client.rs`[^spanner-client].

## Bounded Read Manifest

- `src/rs/vertebra-spanner/src/cursor.rs:82-154` (`classify_statement_uncached`)
- `src/rs/vertebra-spanner/src/client.rs:1006-1042` (`load_from_arrow` Arrow stream producer)

## Contracts & Edge Cases

- Extend `classify_statement_uncached` (`src/rs/vertebra-spanner/src/cursor.rs`) when the leading keyword is `WITH` by skipping comments, hints, quoted names, and parenthesized CTE bodies. Classify top-level `INSERT`, `UPDATE`, and `DELETE` after the CTE list as `StatementKind::Dml`, keeping `WITH ... SELECT` as `StatementKind::Query`.
- In `src/rs/vertebra-spanner/src/client.rs::load_from_arrow`, capture `producer.await` (propagating `JoinError` panics/cancellations as `SpannerError::Internal` / `InvalidArgument` rather than `let _ = producer.await;`) and ensure producer failures surface cleanly even if the receiver loop exits early.

## Test Matrix

- Add Rust `#[cfg(test)]` tests in `cursor.rs` and `client.rs`:
  - `WITH cte AS (SELECT ...) INSERT/UPDATE/DELETE ...` classifies as `StatementKind::Dml` (with and without `THEN RETURN` / `RETURNING` and `@{hint}` prefixes), while `WITH cte AS (...) SELECT ...` stays `StatementKind::Query`.
  - Streaming Arrow producer panic or error propagates cleanly from `load_from_arrow`.
- Extend `src/py/tests/unit/db/adapters/spanner/test_cursor.py` to verify CTE DML statement classification through Python bindings.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-spanner && make dev-ext EXT=spanner && uv run --no-sync pytest src/py/tests/unit/db/adapters/spanner/test_cursor.py -q --tb=short
```

## Acceptance Criteria

- All Spanner items in issue `#541` pass Rust and Python unit tests cleanly.
- `cargo test -p vertebra-spanner`, `make dev-ext EXT=spanner`, and `test_cursor.py` pass with zero errors.

## Notes & Discoveries

- `SpannerError` uses `SpannerError::Protocol` (which maps to gRPC code `13` / `INTERNAL` in `errors.rs`) for `tokio::task::JoinError` panics/cancellations in `load_from_arrow`.
- `in_process_spanner_wire_server` in `src/py/tests/unit/db/adapters/spanner/_doubles.py` returns `row_count_exact` only when `sql.upper().startswith(("UPDATE", "INSERT", "DELETE"))` or `"THEN RETURN" in upper`. Non-returning `WITH ... INSERT/UPDATE/DELETE` statements therefore verify read-write `begin.read_write` routing on `cur.execute` (raising `"No stats returned"` from the double) and full DML acceptance via `cur.executemany`, while `WITH ... THEN RETURN` and `WITH ... SELECT` verify end-to-end results.
- `update_database_ddl_against_emulator` in `spanner_wire_tests` remained ignored (`SPANNER_EMULATOR_HOST` unset); `UV_CACHE_DIR=/tmp/uv-cache` was used for `uv` commands inside the sandbox; lint checks were scoped to `vertebra-spanner` (`cargo fmt`, `cargo clippy`) and `test_cursor.py` (`ruff`, `mypy`, `pyright`) rather than workspace-wide `make lint` while sibling `ch05` tasks are in flight.
