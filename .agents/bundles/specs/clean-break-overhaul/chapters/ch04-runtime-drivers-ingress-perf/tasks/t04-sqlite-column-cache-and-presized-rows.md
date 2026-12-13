---
type: Task
id: "ch04:t04"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "SQLite schema-epoch column-name cache and presized row lists"
description: "Cache SQLite column names per SQL text as Arc<[String]> on each worker, invalidate them through a pool-wide schema epoch with no per-query PRAGMA, carry Arc<[String]> through QueryResult, StatementOutcome, and CursorState, and build Python row lists with PyList::new."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-sqlite/src/worker.rs:1-24"
  - "src/rs/vertebra-sqlite/src/worker.rs:123-211"
  - "src/rs/vertebra-sqlite/src/worker.rs:280-300"
  - "src/rs/vertebra-sqlite/src/worker.rs:370-521"
  - "src/rs/vertebra-sqlite/src/worker.rs:563-601"
  - "src/rs/vertebra-sqlite/src/worker.rs:719-780"
  - "src/rs/vertebra-sqlite/src/worker.rs:866-1055"
  - "src/rs/vertebra-sqlite/src/worker.rs:1088-1236"
  - "src/rs/vertebra-sqlite/src/worker.rs:1264-1347"
  - "src/rs/vertebra-sqlite/src/value.rs::QueryResult"
  - "src/rs/vertebra-sqlite/src/value.rs::StatementOutcome"
  - "src/rs/vertebra-sqlite/src/cursor.rs:27-75"
  - "src/rs/vertebra-sqlite/src/cursor.rs:124-137"
  - "src/rs/vertebra-sqlite/src/cursor.rs:255-277"
  - "src/rs/vertebra-sqlite/src/cursor.rs:507-529"
  - "src/rs/vertebra-sqlite/src/client.rs::outcome_to_rows"
  - "src/rs/vertebra-sqlite/src/client.rs::outcome_to_dicts"
  - "src/rs/vertebra-sqlite/src/client.rs::execute_pipeline"
  - "src/rs/vertebra-sqlite/tests/sqlite_client.rs:48-56"
  - "src/rs/vertebra-sqlite/tests/sqlite_client.rs:340-348"
  - "src/rs/vertebra-sqlite/tests/sqlite_client.rs:575-637"
  - "src/py/tests/unit/db/adapters/sqlite/test_cursor.py::_seeded_cursor_client"
files:
  - src/rs/vertebra-sqlite/src/worker.rs
  - src/rs/vertebra-sqlite/src/value.rs
  - src/rs/vertebra-sqlite/src/cursor.rs
  - src/rs/vertebra-sqlite/src/client.rs
tests:
  - src/rs/vertebra-sqlite/tests/sqlite_client.rs
  - src/py/tests/unit/db/adapters/sqlite/test_cursor.py
estimated_loc: 270
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: 833dc3ee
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

# ch04:t04 — SQLite Schema-Epoch Column-Name Cache and Presized Row Lists

## Objective & Scope Boundary

`fetch_all_query` and `run_statement` in `worker.rs` allocate a fresh `Vec<String>` of column names on every query, and `value.rs` and `client.rs` grow Python lists one `append` at a time[^sqlite-worker][^sqlite-value]. This task caches column names per SQL text on each `WorkerSlot`, invalidates them through one `schema_epoch` shared by the writer and every reader, carries `Arc<[String]>` through `QueryResult`, `StatementOutcome`, and `CursorState`, and builds result lists with `PyList::new`.

Out of scope: the async hand-off helpers in `client.rs` and `cursor.rs`, and the `make dev-ext EXT=sqlite` rebuild. `ch04:t07` migrates the hand-offs, rebuilds, executes the Python tests this task writes, and runs the `point_select_1` comparison.

## Bounded Read Manifest

- `src/rs/vertebra-sqlite/src/worker.rs:1-24` — imports (`parking_lot::{Mutex, RwLock}`) and `STATEMENT_CACHE_CAPACITY = 256`.
- `src/rs/vertebra-sqlite/src/worker.rs:123-211` — `WorkerSlot`, `spawn`, `with_conn`, `WorkerSlot::run_statement`, `signal_close`.
- `src/rs/vertebra-sqlite/src/worker.rs:280-300` — `execute_statement`.
- `src/rs/vertebra-sqlite/src/worker.rs:370-521` — free `fetch_all_query` (column `Vec` at line 380), free `run_statement` (column `Vec` at lines 414-418), `execute_pipeline_internal` (calls `fetch_all_query` at line 481).
- `src/rs/vertebra-sqlite/src/worker.rs:563-601` — `is_ident_start`, `is_ident_continue`, `is_write_keyword`, `skips_lazy_begin_first_token` (the lexical helpers the new classifier follows).
- `src/rs/vertebra-sqlite/src/worker.rs:719-780` — `SqlitePool` fields and `SqlitePool::open` (two `WorkerSlot::spawn` call sites).
- `src/rs/vertebra-sqlite/src/worker.rs:866-1055` — `execute_with_op_id`, `execute_many_with_op_id`, `execute_script_with_op_id`, `fetch_all_with_op_id`, `run_with_op_id`, `run_many_with_op_id`, `execute_pipeline_with_op_id`.
- `src/rs/vertebra-sqlite/src/worker.rs:1088-1236` — `load_from_arrow_with_op_id`, `load_from_arrow_input_with_op_id`, `restore_from_with_op_id`, `rollback_with_op_id`.
- `src/rs/vertebra-sqlite/src/worker.rs:1264-1347` — `mod tests` and its direct `with_conn` test.
- `src/rs/vertebra-sqlite/src/value.rs::QueryResult` and `::StatementOutcome` — the two `columns` fields, `QueryResult::into_py`, `QueryResult::to_py_dicts`.
- `src/rs/vertebra-sqlite/src/cursor.rs:27-75` — `CursorState` (`columns: Option<Vec<String>>`), `install`, `clear_result`.
- `src/rs/vertebra-sqlite/src/cursor.rs:124-137` — `row_to_py_tuple` and `rows_to_py_list` (already uses `PyList::new`).
- `src/rs/vertebra-sqlite/src/cursor.rs:255-277` and `507-529` — the sync and async `description` getters that clone `state.columns`.
- `src/rs/vertebra-sqlite/src/client.rs::outcome_to_rows`, `::outcome_to_dicts`, `::execute_pipeline` — consumers of `outcome.columns` and the two `PyList::empty` + `append` loops (sync and async `execute_pipeline`).
- `src/rs/vertebra-sqlite/tests/sqlite_client.rs:48-56`, `340-348`, `575-637` — the five `Vec` equality assertions on `columns` (lines 55, 347, 582, 590-593, 636).
- `src/py/tests/unit/db/adapters/sqlite/test_cursor.py::_seeded_cursor_client` — the client fixture the new Python tests reuse.

## Contracts & Edge Cases

- **Column-name cache (`worker.rs`)**
  - Add `struct ColumnNameCache { observed_epoch: u64, entries: HashMap<Box<str>, Arc<[String]>> }` with `#[derive(Default)]`.
  - `WorkerSlot` gains `schema_epoch: Arc<AtomicU64>` and `column_cache: Mutex<ColumnNameCache>`. `WorkerSlot::spawn` takes `schema_epoch: Arc<AtomicU64>` as its last parameter.
  - `SqlitePool` gains `schema_epoch: Arc<AtomicU64>` (starts at `0`); `SqlitePool::open` clones it into the writer and every reader.
  - Add `fn resolve_columns(&self, sql: &str, stmt: &rusqlite::Statement<'_>) -> Arc<[String]>` on `WorkerSlot`. It locks `column_cache`; loads `schema_epoch` with `Ordering::Acquire` and, when it differs from `observed_epoch`, clears `entries` and stores the new value; returns `Arc::clone` of the entry for `sql` when `cached.len() == stmt.column_count()`; otherwise builds `Arc<[String]>` from `stmt.column_names()`, clears `entries` first when `entries.len() >= STATEMENT_CACHE_CAPACITY`, inserts, and returns it.
  - Add `fn bump_schema_epoch(&self)` on `WorkerSlot` calling `self.schema_epoch.fetch_add(1, Ordering::Release)`.
  - Add `fn invalidates_sqlite_schema(sql: &str) -> bool`: skip leading ASCII whitespace, `--` line comments, and `/* */` block comments, read the first identifier token with `is_ident_start` / `is_ident_continue`, and return whether it equals (ASCII case-insensitive) `ALTER`, `CREATE`, `DROP`, `ATTACH`, `DETACH`, `VACUUM`, `REINDEX`, `PRAGMA`, or `ROLLBACK`.
  - Free `fetch_all_query`, free `run_statement`, and `execute_pipeline_internal` take `slot: &WorkerSlot` as their second parameter. `fetch_all_query` and `run_statement` replace their `column_names()` collection with `slot.resolve_columns(sql, &stmt)` (`run_statement` only when `col_count > 0`). Their callers (`WorkerSlot::run_statement`, `fetch_all_with_op_id`, `execute_pipeline_with_op_id`) pass the slot.
  - Epoch bumps, all through `slot.bump_schema_epoch()`:
    - Free `run_statement`: after stepping, when `!read_only && invalidates_sqlite_schema(sql)`. Read-only statements pay no classification cost.
    - `execute_with_op_id` and `execute_many_with_op_id`: after a successful call, when `invalidates_sqlite_schema(&sql)`.
    - `execute_pipeline_internal`: set a local `schema_changed` flag when a non-query operation whose SQL satisfies `invalidates_sqlite_schema` succeeds, and bump once after the commit-or-rollback `match` when the flag is set (a rolled-back pipeline bumps too).
    - `execute_script_with_op_id`: after `execute_batch` returns, on success and on error.
    - `load_from_arrow_with_op_id`, `load_from_arrow_input_with_op_id`, `restore_from_with_op_id`, `rollback_with_op_id`: after a successful call.
  - No `PRAGMA schema_version` or other extra SQL runs per query.
- **`Arc<[String]>` columns (`value.rs`, `cursor.rs`, `client.rs`)**
  - `QueryResult::columns` becomes `Arc<[String]>`; `StatementOutcome::columns` becomes `Option<Arc<[String]>>`; `CursorState::columns` becomes `Option<Arc<[String]>>`. Both `description` getters clone the `Arc` and compare with `state.columns.as_deref() == Some(&*columns)`.
  - `outcome_to_rows`, `outcome_to_dicts`, and every other reader of `outcome.columns` in `client.rs` (including the wire and struct helpers `ch03:t10` adds) borrow `&[String]` through `&columns`.
- **Presized lists**
  - `QueryResult::into_py`: build the column list with `PyList::new(py, self.columns.iter().map(|c| PyString::intern(py, c)))` and the row list with `PyList::new` over a `Vec` of tuples collected with `Vec::with_capacity(self.rows.len())`.
  - `QueryResult::to_py_dicts`: intern the keys once into a `Vec<Bound<'_, PyString>>`, collect the dicts into a `Vec::with_capacity(self.rows.len())`, and return `PyList::new(py, dicts)`.
  - Both `execute_pipeline` methods in `client.rs`: collect `item.into_py(py)?` into a `Vec::with_capacity(results.len())` and return `PyList::new(py, items)`.
  - No `unsafe` list construction.
- **Integration assertions (`tests/sqlite_client.rs`)**: line 55 becomes `assert_eq!(&*res.columns, ["id", "name", "score"]);`, line 347 `assert_eq!(&*res.columns, ["n"]);`, and lines 582, 590-593, 636 compare `x.columns.as_deref()` with `Some(["a".to_string()].as_slice())`, `Some(["id".to_string(), "name".to_string()].as_slice())`, and `Some(["id".to_string()].as_slice())`.
- **Edge cases**
  - `ALTER TABLE ... RENAME COLUMN` on the writer keeps the column count; the epoch bump is what refreshes readers.
  - A DDL statement rolled back by `rollback` or `ROLLBACK TO <savepoint>` bumps the epoch, so names cached inside the transaction are dropped.
  - A schema change made by another process is caught only when the column count changes; this matches the stated guard and needs no extra SQL.
  - Empty result sets return an empty list from `PyList::new`.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Cache hit | `src/rs/vertebra-sqlite/tests/sqlite_client.rs`, `test_column_cache_reuses_names_for_repeated_sql` | Two `pool.fetch_all("SELECT id, name FROM t", ...)` calls on a plain in-memory pool return `columns` for which `Arc::ptr_eq` holds, and `pool.run` with the same SQL returns `columns` equal to them. |
| Rename invalidation | `tests/sqlite_client.rs`, `test_column_cache_refreshes_after_schema_change` | After `ALTER TABLE t RENAME COLUMN name TO label` through `pool.execute`, `SELECT * FROM t` reports `label`; after `DROP TABLE` + `CREATE TABLE` with other columns it reports the new names. |
| Reader invalidation | `tests/sqlite_client.rs`, `test_column_cache_epoch_reaches_wal_readers` | On a file-backed WAL pool built like `test_wal_file_concurrent_readers` with `max_readers: 2`, four warm-up `fetch_all("SELECT * FROM t")` calls reach both readers; after a writer `ALTER TABLE t RENAME COLUMN`, four more calls all report the renamed column. |
| Rollback invalidation | `tests/sqlite_client.rs`, `test_column_cache_refreshes_after_rollback` | `pool.begin("IMMEDIATE")`, `ALTER TABLE t RENAME COLUMN`, `SELECT *`, `pool.rollback()`; the next `SELECT *` reports the original name. |
| Script and pipeline invalidation | `tests/sqlite_client.rs`, `test_column_cache_refreshes_after_script_and_pipeline` | A rename through `pool.execute_script` and a rename as a non-query `pool.execute_pipeline` operation each refresh the next `SELECT *`. |
| Classifier | `src/rs/vertebra-sqlite/src/worker.rs` (`mod tests`), `invalidates_sqlite_schema_lexical_classification` | Case table: `"ALTER TABLE t ..."`, `"  -- c\ncreate table x(a)"`, `"/* c */ DROP TABLE x"`, `"PRAGMA foo"`, `"rollback to sp"` are true; `"SELECT 1"`, `"INSERT INTO t VALUES (1)"`, `""` are false. |
| `Arc<[String]>` assertions | `src/rs/vertebra-sqlite/tests/sqlite_client.rs` | The five rewritten assertions pass. |
| Cursor metadata after DDL (runs at `ch04:t07`) | `src/py/tests/unit/db/adapters/sqlite/test_cursor.py`, `test_sync_cursor_description_follows_schema_changes` | With `_seeded_cursor_client()`: `cursor.execute("SELECT * FROM items")`, read `description`, run `client.execute("ALTER TABLE items RENAME COLUMN label TO title")`, execute the same `SELECT` again, and assert `[d[0] for d in cursor.description] == ["id", "title"]`. |
| Row shapes (runs at `ch04:t07`) | `test_cursor.py`, `test_sync_client_row_lists_have_exact_length`, `@pytest.mark.parametrize("row_count", [0, 1, 257])` | After inserting `row_count` rows with `execute_many`, `rows, names = client.fetch_rows("SELECT id, label FROM items")` gives `len(rows) == row_count` and `names == ("id", "label")`, and `client.fetch_dicts("SELECT id, label FROM items")` gives `row_count` dicts whose keys are `["id", "label"]`. |
| `point_select_1` (runs at `ch04:t07`) | `tools.benchmarks.adapters.sql` | `vertebra-sqlite-sync` `point_select_1` does not regress against the pre-task capture. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sqlite --locked -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-sqlite --all-targets --locked -- -D warnings
uv run --no-sync ruff check src/py/tests/unit/db/adapters/sqlite/test_cursor.py
```

## Acceptance Criteria

- [ ] Each `WorkerSlot` returns cached `Arc<[String]>` column names for repeated SQL, and DDL, scripts, restores, Arrow loads, and rollbacks move `schema_epoch` so the writer and every reader refresh on their next query.
- [ ] No per-query `PRAGMA` runs.
- [ ] `QueryResult`, `StatementOutcome`, and `CursorState` hold `Arc<[String]>` columns, and `QueryResult::into_py`, `QueryResult::to_py_dicts`, and both `execute_pipeline` methods build lists with `PyList::new`.
- [ ] `cargo test -p vertebra-sqlite` (including `tests/sqlite_client.rs`), Clippy, and Ruff pass. The rebuild and Python test execution happen in `ch04:t07`.

Compare live column names after SQLite re-prepares a statement. External schema edits can preserve column count.
