---
type: Task
id: "ch04:t04"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "SQLite schema-epoch column-name cache and safe presized row lists"
description: "Cache per-statement Arc<[String]> SQLite column names invalidated by cross-worker schema_epoch without per-query PRAGMA overhead, align QueryResult and StatementOutcome columns, and replace incremental PyList append loops with safe PyList::new."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-sqlite/src/worker.rs:120-215"
  - "src/rs/vertebra-sqlite/src/worker.rs:370-460"
  - "src/rs/vertebra-sqlite/src/worker.rs:715-785"
  - "src/rs/vertebra-sqlite/src/value.rs:330-400"
  - "src/rs/vertebra-sqlite/src/cursor.rs:25-165"
  - "src/rs/vertebra-sqlite/src/client.rs:155-205"
  - "src/rs/vertebra-sqlite/src/client.rs:750-775"
  - "src/rs/vertebra-sqlite/tests/sqlite_client.rs:48-65"
  - "src/rs/vertebra-sqlite/tests/sqlite_client.rs:335-350"
  - "src/rs/vertebra-sqlite/tests/sqlite_client.rs:575-642"
  - "src/py/tests/unit/db/adapters/sqlite/test_cursor.py:1-120"
files:
  - src/rs/vertebra-sqlite/src/worker.rs
  - src/rs/vertebra-sqlite/src/value.rs
  - src/rs/vertebra-sqlite/src/cursor.rs
  - src/rs/vertebra-sqlite/src/client.rs
tests:
  - src/rs/vertebra-sqlite/tests/sqlite_client.rs
  - src/py/tests/unit/db/adapters/sqlite/test_cursor.py
estimated_loc: 210
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: sqlite-worker
    resource: "repo:src/rs/vertebra-sqlite/src/worker.rs::WorkerSlot"
    title: "SQLite worker connection state and statement runner"
  - id: sqlite-value
    resource: "repo:src/rs/vertebra-sqlite/src/value.rs::QueryResult"
    title: "SQLite QueryResult and StatementOutcome to Python conversion"
tags:
  - sqlite
  - performance
  - pyo3
---

# ch04:t04 — SQLite Schema-Epoch Column-Name Cache and Safe Presized Row Lists

## Objective & Scope Boundary

Eliminate per-query `Vec<String>` column-name allocations in `vertebra-sqlite` via a per-worker `ColumnNameCache` invalidated by a cross-worker `schema_epoch: Arc<AtomicU64>` (zero extra SQL `PRAGMA` statements on hot point queries, protecting the measured 0.73 us `point_select_1` latency)[^sqlite-worker][^sqlite-value]. Align both `QueryResult::columns` and `StatementOutcome::columns` on `Arc<[String]>`, and replace incremental `PyList::empty` + `.append()` loops in `value.rs`, `cursor.rs`, and `client.rs` with safe exact-size `PyList::new` calls. Do not migrate async hand-offs in `client.rs` or `cursor.rs` in this task (`ch04:t07` migrates async hand-offs and executes the serialized `make dev-ext EXT=sqlite` rebuild plus before/after `point_select_1` benchmark check).

## Bounded Read Manifest

- `src/rs/vertebra-sqlite/src/worker.rs:120-215` — `WorkerSlot` connection lock and prepared cache setup.
- `src/rs/vertebra-sqlite/src/worker.rs:370-460` — `fetch_all_query` and `run_statement` column extraction.
- `src/rs/vertebra-sqlite/src/worker.rs:715-785` — `SqlitePool` struct fields (`writer`, `readers`, `statement_facts`).
- `src/rs/vertebra-sqlite/src/value.rs:330-400` — `QueryResult`, `StatementOutcome`, `into_py`, `to_py_dicts`, and `PipelineResultItem`.
- `src/rs/vertebra-sqlite/src/cursor.rs:25-165` — `CursorState::columns`, `rows_to_py_list`, and `description_tuple`.
- `src/rs/vertebra-sqlite/src/client.rs:155-205` and `750-775` — `outcome_to_rows`, `outcome_to_dicts`, and `execute_pipeline` result list construction.
- `src/rs/vertebra-sqlite/tests/sqlite_client.rs:48-65`, `335-350`, and `575-642` — integration test `Vec` assertions on `QueryResult::columns` (`55`, `347`) and `StatementOutcome::columns` (`582`, `591`, `636`).
- `src/py/tests/unit/db/adapters/sqlite/test_cursor.py:1-120` — cursor metadata and fetch tests.

## Contracts & Edge Cases

- **Zero-PRAGMA column-name cache (`worker.rs`)**:
  - Add `schema_epoch: Arc<AtomicU64>` on `SqlitePool`, cloned into `writer` and every reader `WorkerSlot`.
  - Add `struct ColumnNameCache { observed_epoch: u64, entries: HashMap<Box<str>, Arc<[String]>> }` with a hard cap of `256` entries (clearing on cap overflow to keep lookup O(1) without extra allocations), stored inside each `WorkerSlot` mutex state alongside `Connection`.
  - Add `fn invalidates_sqlite_schema(sql: &str) -> bool` matching leading ASCII SQL keywords `ALTER`, `CREATE`, `DROP`, `ATTACH`, `DETACH`, `VACUUM`, `REINDEX`, or `PRAGMA`.
  - Add `fn resolve_columns(cache: &mut ColumnNameCache, schema_epoch: &AtomicU64, sql: &str, stmt: &Statement<'_>) -> Arc<[String]>`:
    - Load `let epoch = schema_epoch.load(Ordering::Acquire);`; if `cache.observed_epoch != epoch`, call `cache.entries.clear(); cache.observed_epoch = epoch;`.
    - On cache hit where `cached.len() == stmt.column_count()`, return `Arc::clone(cached)` with zero SQL calls and zero heap allocations.
    - On miss or column-count mismatch, allocate `Arc<[String]>` from `stmt.column_names()`, clear on `>= 256` entries, insert `Arc::clone`, and return it.
  - Whenever `run_statement`, `execute_statement`, `execute_script`, `execute_pipeline`, `restore_from`, or `load_from_arrow` executes schema-mutating SQL (`invalidates_sqlite_schema(sql)` or batch script/restore/DDL), clear the worker's `column_cache.entries` and increment `schema_epoch.fetch_add(1, Ordering::Release)` so all WAL reader workers flush cached column lists before their next query.
  - Never issue `PRAGMA schema_version` per query on `fetch_all_query` or `run_statement`.
- **Consistent `Arc<[String]>` and safe presized `PyList::new` (`value.rs`, `cursor.rs`, `client.rs`)**:
  - Change `QueryResult::columns` from `Vec<String>` to `Arc<[String]>` and `StatementOutcome::columns` from `Option<Vec<String>>` to `Option<Arc<[String]>>`.
  - Update `CursorState::columns` in `cursor.rs` to `Option<Arc<[String]>>` (O(1) `Arc::clone` in `description` getter) and update `client.rs` consumers (`outcome_to_rows`, `outcome_to_dicts`, and any `ch03:t10` wire/struct helpers consuming `outcome.columns`) so `&columns` borrows `&[String]` uniformly.
  - Update the five `Vec` equality assertions in `src/rs/vertebra-sqlite/tests/sqlite_client.rs` (lines `55`, `347`, `582`, `591`, and `636`) to compare `&[String]` views via `res.columns.as_ref()` (against `["id", "name", "score"]` / `["n"]`) and `outcome.columns.as_deref()` (against `Some(["a".to_string()].as_slice())` / `Some(["id".to_string(), "name".to_string()].as_slice())` / `Some(["id".to_string()].as_slice())`) so `cargo test -p vertebra-sqlite` compiles without `PartialEq<Vec<_>>` mismatches.
  - Replace incremental `PyList::empty` + `.append()` loops in `QueryResult::into_py`, `QueryResult::to_py_dicts`, and `execute_pipeline` (`client.rs`) with safe `PyList::new(py, exact_size_vec)` / `PyList::new(py, exact_size_iter)` (matching existing `src/rs/vertebra-sqlite/src/cursor.rs::rows_to_py_list`, with zero hand-rolled `unsafe PyList_New`/`PyList_SET_ITEM`).
  - In `QueryResult::to_py_dicts` and `QueryResult::into_py`, pre-intern column names once per query via `PyString::intern(py, col.as_str())` before looping over rows.
- **Edge cases**:
  - `ALTER TABLE ADD COLUMN` or `DROP TABLE` + `CREATE TABLE` on the writer increments `schema_epoch` (`Ordering::Release`), invalidating cached `SELECT *` column names on the writer and all WAL readers immediately.
  - Empty result sets (`rows.is_empty()`) return `PyList::empty(py)` cleanly.
  - Column-count guard (`cached.len() == stmt.column_count()`) catches out-of-band external schema additions even if another process modified the SQLite file.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Cache hit and cross-worker `schema_epoch` invalidation | `src/rs/vertebra-sqlite/src/worker.rs` | Repeated `SELECT *` reuses identical `Arc::ptr_eq` column array with zero extra SQL queries; `ALTER TABLE ADD COLUMN` and `DROP TABLE` + recreate increment `schema_epoch` and refresh column lists across writer and WAL readers. |
| Integration test `Arc<[String]>` column assertions | `src/rs/vertebra-sqlite/tests/sqlite_client.rs` | All five `QueryResult::columns` (`55`, `347`) and `StatementOutcome::columns` (`582`, `591`, `636`) assertions pass via `as_ref()` / `as_deref()`. |
| Safe presized tuple and dict row outputs | `src/py/tests/unit/db/adapters/sqlite/test_cursor.py` | Empty, single-row, and multi-row `fetchall`/`fetchmany` and dict queries match expected column names and values after DDL changes. |
| `point_select_1` non-regression (`PERF-01`, run at `ch04:t07`) | `tools.benchmarks.adapters.sql` | `vertebra-sqlite-sync` `point_select_1` latency does not regress from baseline after rebuilding `_sqlite`. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sqlite --locked -q
uv run --no-sync ruff check src/py/tests/unit/db/adapters/sqlite/test_cursor.py
```

## Acceptance Criteria

- [ ] `WorkerSlot` caches `Arc<[String]>` column names per SQL statement for both `QueryResult` and `StatementOutcome`, invalidated via `schema_epoch` on DDL/script/restore without per-query `PRAGMA schema_version`.
- [ ] `QueryResult::into_py`, `QueryResult::to_py_dicts`, `rows_to_py_list`, and `execute_pipeline` construct exact-length `PyList` outputs using safe `PyList::new` with zero `unsafe` list boilerplate and once-per-query interned column names.
- [ ] `cargo test -p vertebra-sqlite` (including `tests/sqlite_client.rs`) and Ruff checks pass (`make dev-ext EXT=sqlite`, `test_cursor.py`, and before/after `point_select_1` check run at `ch04:t07`).
