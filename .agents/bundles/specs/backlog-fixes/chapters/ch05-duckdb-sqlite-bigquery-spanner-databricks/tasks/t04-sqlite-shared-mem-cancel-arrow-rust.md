---
type: Task
id: "ch05:t04"
chapter_id: ch05-duckdb-sqlite-bigquery-spanner-databricks
title: "Fix SQLite shared in-memory URI mode, cancelled fetch reset, and Rust Arrow schema hints (#466)"
description: "Enable SQLITE_OPEN_URI and omit incompatible WAL pragmas for shared in-memory SQLite URIs, reset cancelled statements cleanly, and add schema_hints to execute_select_to_arrow."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-sqlite/src/config.rs:98-159"
  - "src/rs/vertebra-sqlite/src/worker.rs:251-297"
  - "src/rs/vertebra-sqlite/src/worker.rs:408-470"
  - "src/rs/vertebra-sqlite/src/worker.rs:1176-1215"
  - "src/rs/vertebra-sqlite/src/arrow_bridge.rs:190-260"
files:
  - src/rs/vertebra-sqlite/src/config.rs
  - src/rs/vertebra-sqlite/src/worker.rs
  - src/rs/vertebra-sqlite/src/arrow_bridge.rs
tests:
  - src/py/tests/unit/db/adapters/sqlite/test_config.py
  - src/py/tests/unit/db/adapters/sqlite/test_cursor.py
estimated_loc: 180
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: sqlite-config
    resource: repo:src/rs/vertebra-sqlite/src/config.rs::SqliteClientConfig
    title: "SQLite config URI and shared-memory pragma selection"
  - id: sqlite-worker
    resource: repo:src/rs/vertebra-sqlite/src/worker.rs::open_worker_connection
    title: "SQLite worker connection open flags and statement execution"
  - id: sqlite-arrow
    resource: repo:src/rs/vertebra-sqlite/src/arrow_bridge.rs::execute_select_to_arrow
    title: "SQLite Arrow IPC stream builder and schema inference"
tags:
  - sqlite
  - shared-memory
  - arrow
  - cancellation
completed_at: 2026-12-16T01:53:52Z
blocked_reason: null
---

# Task ch05:t04 — Fix SQLite shared in-memory URI mode, cancelled fetch reset, and Rust Arrow schema hints (#466)

## Objective & Scope Boundary

Fix shared in-memory SQLite URI handling (`file:name?mode=memory&cache=shared` and bare `?mode=memory&cache=shared`), ensure cancelled fetches reset cached statements cleanly without dirty state, and add explicit Arrow schema hints to `execute_select_to_arrow` and `SqlitePool` (`config.rs`, `worker.rs`, `arrow_bridge.rs`)[^sqlite-config][^sqlite-worker][^sqlite-arrow]. Covers the Rust core of GitHub issue `#466` (PyO3/Python bindings are `ch05:t05`).

## Bounded Read Manifest

- `src/rs/vertebra-sqlite/src/config.rs:98-159` (`is_plain_in_memory`, `is_shared_in_memory`, `is_uri`, `initialization_pragmas`)
- `src/rs/vertebra-sqlite/src/worker.rs:251-297` (`open_worker_connection`) and `src/rs/vertebra-sqlite/src/worker.rs:408-470` (`collect_rows`, `fetch_all_query`, `run_statement`)
- `src/rs/vertebra-sqlite/src/worker.rs:1176-1215` (`SqlitePool::select_to_arrow*`)
- `src/rs/vertebra-sqlite/src/arrow_bridge.rs:190-260` (`execute_select_to_arrow`, `infer_decl_data_type`)

## Contracts & Edge Cases

- Update `SqliteClientConfig::is_shared_in_memory()` and `is_uri()` (`src/rs/vertebra-sqlite/src/config.rs`) to recognize `mode=memory` and `cache=shared` URIs, enabling `OpenFlags::SQLITE_OPEN_URI` whenever `is_uri() || is_shared_in_memory()`. Skip `PRAGMA journal_mode = WAL` for `is_in_memory()` databases so shared in-memory pools open multiple connections sharing one named memory catalog.
- In `src/rs/vertebra-sqlite/src/worker.rs::collect_rows` and `execute_select_to_arrow`, ensure `rows` is dropped and `stmt.reset()` / `stmt.clear_bindings()` is guaranteed before returning on error or cancellation (`SQLITE_INTERRUPT`) so reused cached statements never leak dirty bindings or partial row state.
- Add `schema_hints: Option<&[(String, DataType)]>` (or `HashMap<String, DataType>`) to `execute_select_to_arrow` (`arrow_bridge.rs`) and `SqlitePool::select_to_arrow_with_op_id` (`worker.rs`), overriding inferred `decl_type`/first-row types (including empty or all-NULL expression columns) and coercing cell values via `ColumnBuilder`.

## Test Matrix

- Add Rust `#[cfg(test)]` tests in `config.rs`, `worker.rs`, and `arrow_bridge.rs`:
  - Two independent `SqlitePool` instances on `file:mem_shared_test?mode=memory&cache=shared` (and WAL-mode skipped on `mode=memory`) observe tables written by each other.
  - Cancelled `fetch_all` / `run_statement` leaves the cached statement clean for immediate subsequent execution with different parameters.
  - Explicit `schema_hints` override inferred types on empty, all-NULL, and mixed-type SQLite expression columns.
- Extend `src/py/tests/unit/db/adapters/sqlite/test_config.py` and `test_cursor.py` for shared in-memory URI parsing and cancelled-fetch cursor reuse.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sqlite && make dev-ext EXT=sqlite && uv run --no-sync pytest src/py/tests/unit/db/adapters/sqlite/test_config.py src/py/tests/unit/db/adapters/sqlite/test_cursor.py -q --tb=short
```

## Acceptance Criteria

- Pooled and cross-client connections to shared in-memory SQLite URIs share tables with `SQLITE_OPEN_URI` enabled.
- Cancelled fetches leave prepared statements and cursors clean for reuse.
- `execute_select_to_arrow` honors explicit Arrow schema hints on empty, NULL, and mixed columns.
