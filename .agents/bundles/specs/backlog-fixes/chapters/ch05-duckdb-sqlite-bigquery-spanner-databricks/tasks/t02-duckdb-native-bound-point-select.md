---
type: Task
id: "ch05:t02"
chapter_id: ch05-duckdb-sqlite-bigquery-spanner-databricks
title: "Add bound point-select fast path in vertebra-duckdb (#465)"
description: "Add a specialized prepared single-row point-select path in DuckDBInner, SyncDuckDBClient, and AsyncDuckDBClient with minimal allocations and update _duckdb.pyi."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch05:t01"
read_set:
  - "src/rs/vertebra-duckdb/src/inner.rs:1078-1106"
  - "src/rs/vertebra-duckdb/src/inner.rs:1274-1300"
  - "src/rs/vertebra-duckdb/src/client.rs:510-568"
  - "src/rs/vertebra-duckdb/src/client.rs:860-928"
  - "src/py/vertebra/_duckdb.pyi:143-205"
files:
  - src/rs/vertebra-duckdb/src/inner.rs
  - src/rs/vertebra-duckdb/src/client.rs
  - src/py/vertebra/_duckdb.pyi
tests:
  - src/py/tests/unit/db/adapters/duckdb/test_cursor.py
estimated_loc: 160
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 09acc1c10
sources:
  - id: duck-inner
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner.query_sql
    title: "DuckDBInner query dispatch and worker checkout"
  - id: duck-client
    resource: repo:src/rs/vertebra-duckdb/src/client.rs::SyncDuckDBClient
    title: "PyO3 SyncDuckDBClient and AsyncDuckDBClient bindings"
tags:
  - duckdb
  - performance
  - point-select
completed_at: 2026-12-16T14:51:37Z
blocked_reason: null
---

# Task ch05:t02 — Add bound point-select fast path in vertebra-duckdb (#465)

## Objective & Scope Boundary

Add a specialized prepared point-select execution path in `DuckDBInner`[^duck-inner], `SyncDuckDBClient`, and `AsyncDuckDBClient`[^duck-client] that stops after fetching at most one row without allocating multi-row `Vec<Vec<DuckValue>>` buffers, and document the signatures in `src/py/vertebra/_duckdb.pyi`. Covers the native Rust layer of GitHub issue `#465` (Python driver wiring is `ch05:t03`).

## Bounded Read Manifest

- `src/rs/vertebra-duckdb/src/inner.rs:1078-1106` (`run_statement`) and `src/rs/vertebra-duckdb/src/inner.rs:1274-1300` (`query_sql`)
- `src/rs/vertebra-duckdb/src/client.rs:510-568` (`SyncDuckDBClient` single-call methods)
- `src/rs/vertebra-duckdb/src/client.rs:860-928` (`AsyncDuckDBClient` single-call methods)
- `src/py/vertebra/_duckdb.pyi:143-205` (stub signatures)

## Contracts & Edge Cases

- Add `DuckDBInner::query_point_sql(sql, params, cancel_flag)` returning `Option<(Vec<String>, Vec<DuckValue>)>` using cached prepared statements, stepping `rows.next()` once and dropping the row iterator immediately after reading the first row (no `json_col_flags` or multi-row `Vec` allocations when unnecessary).
- Expose `fetch_point_dict(sql, params=None) -> dict[str, Any] | None` and `fetch_point_row(sql, params=None) -> tuple[tuple[Any, ...] | None, tuple[str, ...]]` (or optimize `fetch_value` to use `query_point_sql`) on both `SyncDuckDBClient` and `AsyncDuckDBClient`, returning `None` cleanly on 0-row misses and rejecting read-only violations or NUL bytes identically to `query_sql`.
- Update `src/py/vertebra/_duckdb.pyi` so `make stubtest` validates all new methods on both `SyncDuckDBClient` and `AsyncDuckDBClient`.

## Test Matrix

- Add Rust `#[cfg(test)]` tests in `src/rs/vertebra-duckdb/src/inner.rs` covering bound point-select hit, 0-row miss, positional/named parameters, and read-only rejection.
- Extend `src/py/tests/unit/db/adapters/duckdb/test_cursor.py` with sync and async tests verifying `fetch_point_dict` / `fetch_point_row` / `fetch_value` on hits, misses (`None`), NULL columns, and bound parameters.

## Verification

```bash
make dev-ext EXT=duckdb && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-duckdb && uv run --no-sync mypy src/py/vertebra/_duckdb.pyi src/py/tests/unit/db/adapters/duckdb/test_cursor.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb/test_cursor.py -q --tb=short
```

## Acceptance Criteria

- `query_point_sql` fetches single rows directly via prepared statements without multi-row buffer allocation.
- `SyncDuckDBClient` and `AsyncDuckDBClient` expose identical sync/async point-select methods matching `_duckdb.pyi`.
- `cargo test -p vertebra-duckdb`, `make dev-ext EXT=duckdb`, and `test_cursor.py` pass cleanly.

## Notes & Discoveries

- Added `PointRow` type alias, `PointColumnMode`, `PointQueryResult`, `DuckDBInner::query_point_sql`, and `DuckDBInner::run_point_statement` in `src/rs/vertebra-duckdb/src/inner.rs`, keeping `src/rs/vertebra-duckdb/src/exec.rs` and `src/rs/vertebra-duckdb/src/cursor.rs` unmodified to stay within owned `files:`.
- `fetch_value` on both `SyncDuckDBClient` and `AsyncDuckDBClient` now executes via `run_point_statement` with `PointColumnMode::None` and converts the single row through `outcome_to_value` so `UUID` / `TIMESTAMPTZ` hints and `NotFoundError` semantics remain unchanged.
- In sandboxed environments where `~/.cache/uv` is read-only, `UV_CACHE_DIR=/tmp/uv-cache` is required for `make dev-ext` and `uv run` commands.
