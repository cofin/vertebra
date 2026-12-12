---
type: Task
id: "ch04:t01"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "DuckDB prepare_cached reuse and strict invalidation"
description: "Switch DuckDB statement execution to Connection::prepare_cached with multi-statement, whitespace, DDL, rollback, savepoint, Arrow bulk-load invalidation, and shared coverage for ch03 wire-encoding queries."
worksheet_format: full
status: stable
state: pending
priority: P0
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-duckdb/src/exec.rs:91-192"
  - "src/rs/vertebra-duckdb/src/exec.rs:258-354"
  - "src/rs/vertebra-duckdb/src/exec.rs:490-615"
  - "src/rs/vertebra-duckdb/src/sql.rs:35-185"
  - "src/rs/vertebra-duckdb/src/inner.rs:156-250"
  - "src/rs/vertebra-duckdb/src/inner.rs:300-370"
  - "src/rs/vertebra-duckdb/src/inner.rs:930-1105"
files:
  - src/rs/vertebra-duckdb/src/exec.rs
  - src/rs/vertebra-duckdb/src/inner.rs
  - src/rs/vertebra-duckdb/src/sql.rs
tests:
  - src/py/tests/unit/db/adapters/duckdb/test_prepare_cache.py
estimated_loc: 230
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: duckdb-exec
    resource: "repo:src/rs/vertebra-duckdb/src/exec.rs::query_rows_on_conn"
    title: "DuckDB driver statement execution and Arrow bulk loaders"
  - id: duckdb-inner
    resource: "repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner"
    title: "DuckDB worker pool, transactions, and savepoints"
  - id: duckdb-sql
    resource: "repo:src/rs/vertebra-duckdb/src/sql.rs::is_mutating_sql"
    title: "DuckDB SQL classification and statement splitter"
tags:
  - duckdb
  - performance
  - prepared-statements
---

# ch04:t01 — DuckDB `prepare_cached` Reuse and Strict Invalidation

## Objective & Scope Boundary

Replace unconditional `conn.prepare(sql)` calls in `vertebra-duckdb` with `Connection::prepare_cached` backed by per-worker capacity and cross-worker schema epoch invalidation[^duckdb-exec][^duckdb-inner]. Enforce strict bypass and flush rules for multi-statement strings, leading or trailing whitespace, DDL/schema mutations, transaction and savepoint rollbacks, and Arrow bulk loads. Route `ch03:t13`'s DuckDB wire-encoding and struct-hydration queries (`fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs`) through the same cached execution path. Do not touch `client.rs`, `_duckdb.pyi`, or Python adapter config in this task (`ch04:t02` wires the Python config argument, and `ch04:t08` performs the serialized `make dev-ext EXT=duckdb` rebuild).

## Bounded Read Manifest

- `src/rs/vertebra-duckdb/src/exec.rs:91-192` — `execute_statement_on_conn` and `query_rows_on_conn`.
- `src/rs/vertebra-duckdb/src/exec.rs:258-354` — `query_arrow_payload_on_conn` and `stream_arrow_shm_batches_on_conn`.
- `src/rs/vertebra-duckdb/src/exec.rs:490-615` — `load_arrow_on_conn` and `load_arrow_stream_on_conn`.
- `src/rs/vertebra-duckdb/src/sql.rs:35-185` — `is_read_only_sql`, `has_multiple_statements`, `is_mutating_sql`, `leading_sql_keyword`.
- `src/rs/vertebra-duckdb/src/inner.rs:156-250` — `WorkerSlot` definition and connection open helpers.
- `src/rs/vertebra-duckdb/src/inner.rs:300-370` — `DuckDBInner::open`.
- `src/rs/vertebra-duckdb/src/inner.rs:930-1105` — `load_arrow_bulk`, `rollback_tx`, `rollback_to_savepoint_tx`.

## Symbol & Signature Contracts

1. **`src/rs/vertebra-duckdb/src/sql.rs`**:
   - Promote `pub(crate) fn has_multiple_statements(sql: &str) -> bool`[^duckdb-sql].
   - Add `pub(crate) fn invalidates_schema_cache(sql: &str) -> bool` returning `true` when `leading_sql_keyword(sql)` matches (ASCII case-insensitive) any of `ALTER`, `DROP`, `CREATE`, `SET`, `USE`, `ATTACH`, `DETACH`, `LOAD`, `INSTALL`, `PRAGMA`, `RESET`, `REPLACE`, `COPY`, `IMPORT`, or `EXPORT`.
   - Add `pub(crate) fn cacheable_single_statement(sql: &str) -> Option<&str>`: trim leading/trailing ASCII whitespace; return `None` if trimmed is empty, `has_multiple_statements(trimmed)` is `true`, or `invalidates_schema_cache(trimmed)` is `true`; otherwise return `Some(trimmed)`.
2. **`src/rs/vertebra-duckdb/src/inner.rs`**:
   - Add `pub(crate) statement_cache_size: usize` and `schema_epoch: AtomicU64` to `DuckDBInner`.
   - Add `observed_epoch: u64` to `WorkerSlot` and configure `conn.set_prepared_statement_cache_capacity(statement_cache_size)` when each connection opens.
   - Add `pub(crate) fn open_with_statement_cache_size(..., statement_cache_size: usize)` and keep `DuckDBInner::open` delegating to it with default `256` so existing `client.rs` callers continue compiling until `ch04:t02` wires the Python argument.
   - Add `fn sync_worker_cache(worker: &mut WorkerSlot, conn: &Connection, schema_epoch: &AtomicU64)` that flushes `conn.flush_prepared_statement_cache()` and updates `worker.observed_epoch` whenever `worker.observed_epoch != schema_epoch.load(Ordering::Acquire)`.
   - Add `fn bump_schema_epoch(&self, conn: &Connection)` that flushes `conn.flush_prepared_statement_cache()` and increments `self.schema_epoch.fetch_add(1, Ordering::Release)`. Call it after schema-invalidating statements, `load_arrow_bulk`, `rollback_tx`, and `rollback_to_savepoint_tx`.
3. **`src/rs/vertebra-duckdb/src/exec.rs`**:
   - Update `execute_statement_on_conn`, `query_rows_on_conn`, `query_arrow_payload_on_conn`, and `stream_arrow_shm_batches_on_conn` (plus any helper in `exec.rs`/`inner.rs` backing `ch03:t13`'s `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, and `fetch_structs`) to accept `use_statement_cache: bool` (derived from `inner.statement_cache_size > 0`).
   - When `use_statement_cache` is `true` and `cacheable_single_statement(sql)` returns `Some(key)`, acquire the statement via `conn.prepare_cached(key)`. If binding or stepping returns an error, call `stmt.discard()` before returning the error so failed plans are evicted.
   - When `use_statement_cache` is `false` or `cacheable_single_statement(sql)` is `None`, call `conn.prepare(sql)`.
   - After `load_arrow_on_conn` and `load_arrow_stream_on_conn` finish successfully (which may create or replace target tables), flush the connection cache via `conn.flush_prepared_statement_cache()`.
   - Because `ch03:t13`'s `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, and `fetch_structs` execute through `DuckDBInner::run_statement` and `query_rows_on_conn` in `inner.rs`/`exec.rs`, routing `query_rows_on_conn` (and any `ch03:t13` `exec.rs` query helper) through `prepare_cached` gives every direct wire-encoding and struct-hydration query identical statement reuse and cross-worker `schema_epoch` invalidation.

## Edge Cases & Error Semantics

- **Multi-statement SQL**: `"SELECT 1; SELECT 2"` and `"CREATE TABLE t(a INT); INSERT INTO t VALUES (1)"` return `None` from `cacheable_single_statement`, bypass `prepare_cached`, and never poison the cache.
- **Leading/trailing whitespace and semicolons**: `"  SELECT ?  "` and `"SELECT ?"` normalize to the same trimmed key when no second statement exists; whitespace-only input returns `None` and follows existing empty-SQL behavior.
- **Schema change across pooled workers**: Worker A runs `ALTER TABLE items ADD COLUMN extra INT` or `SET schema = 'alt'`; `bump_schema_epoch` increments `schema_epoch`, causing Worker B to flush its prepared cache before running `SELECT * FROM items`.
- **Transaction rollback and savepoint rollback**: Rolling back a `CREATE TABLE` or `ALTER TABLE` inside a transaction or `ROLLBACK TO SAVEPOINT` flushes cached statements on that connection and bumps `schema_epoch` so subsequent queries do not hit stale catalog bindings.
- **Arrow bulk load**: Loading an Arrow table via `CREATE TABLE IF NOT EXISTS` flushes the cache so queries referencing the new or altered table re-bind cleanly.
- **Interrupted or failed cached query**: If `cancel_flag` fires or binding/execution fails on a cached statement, `CachedStatement::discard(stmt)` evicts the partially stepped handle before returning the error.
- **Disabled cache (`statement_cache_size == 0`)**: Every statement bypasses `prepare_cached` and runs through `conn.prepare(sql)`.

## Public-Seam Test Blueprint

- Add Rust unit tests in `src/rs/vertebra-duckdb/src/sql.rs` and `src/rs/vertebra-duckdb/src/exec.rs` covering:
  - `cacheable_single_statement` on plain `SELECT`, whitespace-padded `SELECT`, multi-statement SQL, comments before `ALTER`/`DROP`/`SET`, and empty SQL.
  - Repeated `query_rows_on_conn` hits cache, `ALTER TABLE` + `DROP TABLE` + `SET schema` invalidate across workers via `schema_epoch`, and execution error discards the cached handle.
- Create `src/py/tests/unit/db/adapters/duckdb/test_prepare_cache.py` exercising through `SyncDuckDBClient` and `AsyncDuckDBClient` (executed against the rebuilt `_duckdb` extension at the serialized `ch04:t08` rebuild checkpoint):
  - Repeated parameterized `SELECT` and `INSERT` queries returning identical results after cache warm-up, including `ch03:t13`'s `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, and `fetch_structs`.
  - `ALTER TABLE ADD COLUMN`, `DROP TABLE` + recreate with changed column types, `SET search_path`/`USE`, multi-statement SQL, whitespace variants, `ROLLBACK` after DDL, `ROLLBACK TO SAVEPOINT` after DDL, and Arrow bulk load followed by `SELECT *`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-duckdb --locked -q
uv run --no-sync ruff check src/py/tests/unit/db/adapters/duckdb/test_prepare_cache.py
```

## Acceptance Criteria

- [ ] `execute_statement_on_conn`, `query_rows_on_conn`, `query_arrow_payload_on_conn`, `stream_arrow_shm_batches_on_conn`, and all `ch03:t13` DuckDB query helpers reuse prepared statements via `Connection::prepare_cached` for cacheable single statements.
- [ ] Multi-statement SQL, DDL/schema mutations, transaction/savepoint rollbacks, and Arrow bulk loads bypass or flush the cache across all worker connections via `schema_epoch`.
- [ ] Execution failures call `CachedStatement::discard` so broken handles never remain cached.
- [ ] Rust unit tests (`cargo test -p vertebra-duckdb`) and Ruff checks on `test_prepare_cache.py` pass with zero warnings (Python execution of `test_prepare_cache.py` runs at `ch04:t08` after the serialized `make dev-ext EXT=duckdb` rebuild).

## Notes & Discoveries

- Verified against `duckdb = "=1.20001.0"` in Cargo lockfile: `Connection::prepare_cached(&self, sql: &str) -> Result<CachedStatement<'_>>`, `Connection::set_prepared_statement_cache_capacity(&self, capacity: usize)`, `Connection::flush_prepared_statement_cache(&self)`, and `CachedStatement::discard(self)` are all available with no crate bump required.
