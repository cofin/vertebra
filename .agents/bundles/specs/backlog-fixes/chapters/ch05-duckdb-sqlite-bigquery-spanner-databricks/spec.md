---
type: Spec
parent_flow: backlog-fixes
chapter_id: ch05-duckdb-sqlite-bigquery-spanner-databricks
title: "DuckDB, SQLite, BigQuery, Spanner, and Databricks Backlog Fixes"
description: "Resolve 11 backlog issues (#464-#472, #480, #541) across DuckDB, SQLite, DB-API, BigQuery, Cloud Spanner, and Databricks native drivers and SQLSpec adapters in one stacked PR."
status: draft
state: completed
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
last_reviewed_commit: 09acc1c10
created_at: "2026-12-15T22:26:00Z"
tags:
  - duckdb
  - sqlite
  - bigquery
  - spanner
  - databricks
  - dbapi
  - sqlspec
sources:
  - id: duck-values
    resource: repo:src/rs/vertebra-duckdb/src/values.rs::duck_value_to_py
    title: "DuckDB Rust-to-Python value conversion and bound parameter extraction"
  - id: duck-exec
    resource: repo:src/rs/vertebra-duckdb/src/exec.rs::collect_rows
    title: "DuckDB query execution and column logical type inspection"
  - id: duck-driver
    resource: repo:src/py/vertebra/db/adapters/duckdb/driver.py::SyncDuckDBDriver
    title: "DuckDB sync/async Python drivers and httpfs dynamic secret wrapper"
  - id: sqlite-config
    resource: repo:src/rs/vertebra-sqlite/src/config.rs::SqliteClientConfig
    title: "SQLite URI detection and initialization PRAGMA builder"
  - id: sqlite-worker
    resource: repo:src/rs/vertebra-sqlite/src/worker.rs::SqlitePool
    title: "SQLite worker pool, statement cancellation, and reader/writer routing"
  - id: sqlite-arrow
    resource: repo:src/rs/vertebra-sqlite/src/arrow_bridge.rs::execute_select_to_arrow
    title: "SQLite Arrow IPC streaming and schema inference"
  - id: dbapi-sync
    resource: repo:src/py/vertebra/db/dbapi/_sync.py::_BaseDBAPIConnection
    title: "Standalone DB-API autocommit, cursor routing, and transaction lifecycle"
  - id: bq-client
    resource: repo:src/rs/vertebra-bigquery/src/client.rs::BigQueryClient.collect_query_response_pages
    title: "BigQuery REST polling loop and query response collection"
  - id: bq-codec
    resource: repo:src/rs/vertebra-bigquery/src/codec.rs::parse_query_parameters_json
    title: "BigQuery query parameter descriptors, cell decoding, and job promotion"
  - id: bq-driver
    resource: repo:src/py/vertebra/db/adapters/bigquery/driver.py::SyncBigQueryDriver
    title: "BigQuery sync/async Python drivers and cursor/session hooks"
  - id: sqlspec-bq
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py::BigQuerySyncDriver
    title: "SQLSpec BigQuery sync/async adapters and tenant enforcement"
  - id: spanner-rw-tx
    resource: repo:src/rs/vertebra-spanner/src/rw_tx.rs::SpannerReadWriteTx
    title: "Cloud Spanner interactive ReadWrite transaction handle"
  - id: spanner-cursor
    resource: repo:src/rs/vertebra-spanner/src/cursor.rs::classify_statement_uncached
    title: "Cloud Spanner statement classification and buffered cursor bindings"
  - id: sqlspec-spanner
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py::_SyncSpannerAsyncProxy
    title: "SQLSpec Spanner async config, connection proxy, and dialect resolution"
  - id: sqlspec-spanner-events
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py::SpannerEventQueueStore
    title: "SQLSpec Spanner event queue DDL and Spangres options handling"
  - id: dbx-driver
    resource: repo:src/py/vertebra/db/adapters/databricks/driver.py::SyncDatabricksDriver
    title: "Databricks sync/async Python drivers"
---

# Chapter 5: DuckDB, SQLite, BigQuery, Spanner, and Databricks

<!-- truth: start -->
- Resolves all 11 engine, DB-API, and SQLSpec backlog issues (`#464`–`#472`, `#480`, `#541`) across 18 worksheets (`ch05:t01`–`ch05:t18`) targeting one stacked PR.
- Multi-concern or multi-engine issues (`#465`, `#466`, `#467`, `#468`, `#470`, `#541`) split into 2–3 ordered worksheets so every task edits at most 4 `files:`, stays below ~220 LOC, and keeps ready tasks on separate files.
- Shared `ch05` files (`duckdb/driver.py`, `duckdb/test_*.py`, `sqlite/worker.py`, `databricks/driver.py`, `bigquery/lib.rs`, `bigquery/driver.py`, `spanner/cursor.rs`, `spanner/driver.py`) are serialized via `depends_on` edges (`t01 -> t02 -> t03`, `t04 -> t05`, `t06 -> t18`, `t08 -> t09 -> t10 -> t11`, `t12 -> t13 -> t14 -> {t07, t15, t17}`).
- Native Rust edits rebuild `vertebra-duckdb`, `vertebra-sqlite`, `vertebra-bigquery`, and `vertebra-spanner` via `make dev-ext` / `make dev` before running `pytest` and `stubtest`.
- Shared OKF limitation chapters (`.agents/bundles/knowledge/domains/data/{sqlite,database-driver,rust-driver-crate,gcp-bigquery-and-spanner-drivers}-limitations.md` and `extensions/sqlspec-limitations.md`) are updated in `ch12-packaging-and-docs` (`#529`).
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Scope & Verified Baseline

This chapter covers all 11 backlog issues assigned to `ch05-duckdb-sqlite-bigquery-spanner-databricks` (`#464`–`#472`, `#480`, `#541`). Direct inspection of the live codebase established these verified baselines:

- **DuckDB (`#464`, `#465`)**: `duck_value_to_py` maps `DuckValue::Timestamp` unconditionally to a UTC-aware `datetime` (truncating nanoseconds via `/ 1_000`) and `collect_rows` decodes `UUID` columns as `DuckValue::Text` strings rather than `uuid.UUID` (`test_driver.py` asserts `.replace(tzinfo=None)` and `str(...)`), while `_wrap_secret_call` in `duckdb/driver.py` refreshes rejected 401/403 dynamic secrets and re-raises without retrying once (`#464`)[^duck-values][^duck-exec][^duck-driver]. Bound single-row lookups (`select_one`, `select_one_or_none`, `select_value`) route through full `run_statement` multi-row collection (`#465`)[^duck-driver].
- **SQLite (`#466`)**: `SqliteClientConfig::initialization_pragmas` emits `PRAGMA journal_mode = WAL` for `file:...?mode=memory&cache=shared` and `is_uri()` only checks leading `file:` (`open_worker_connection` skips `SQLITE_OPEN_URI` otherwise); `execute_select_to_arrow` infers schema solely from `decl_type` or the first row with no explicit schema hint parameter; and cancelled fetches need clean statement reset verification (`#466`)[^sqlite-config][^sqlite-worker][^sqlite-arrow].
- **DB-API (`#467`)**: `BigQueryConfig`, `SpannerConfig`, and `DatabricksConfig` set `requires_statement_autocommit = True`, causing `SyncDBAPIConnection` / `AsyncDBAPIConnection` to reject `autocommit=False` with `NotSupportedError`; `SyncDatabricksDriver` / `AsyncDatabricksDriver` also lack `begin()`, `commit()`, and `rollback()` (`#467`)[^dbapi-sync][^dbx-driver].
- **BigQuery (`#468`, `#469`, `#541`)**: `collect_query_response_pages` polls `jobComplete=false` without sleep, backoff, or an iteration cap; `codec.rs` uses lossy fallbacks for invalid base64 `BYTES`, `BOOL`, `INT64`/`FLOAT64`, and unknown compression codecs, skips `BEGIN TRANSACTION` promotion in `requires_jobs_insert_sql`, and drops nested `ARRAY`/`STRUCT`/`RANGE` fields in `{parameterType, parameterValue}` descriptors (`#541`)[^bq-client][^bq-codec]. `CursorQueryOptions` hardcodes `create_session: false` and `BigQuerySyncDriver`/`BigQueryAsyncDriver` reject all `tenant_id` calls even when `session_enabled=True` (`#468`)[^bq-driver][^sqlspec-bq]. BigQuery drivers lack `pipeline()` (`#469`)[^bq-driver].
- **Spanner (`#470`, `#471`, `#472`, `#541`)**: `classify_statement_uncached` routes `WITH` CTE DML to `StatementKind::Query` and `load_from_arrow` discards `producer.await` (`#541`)[^spanner-cursor]. `build_spanner_cursor_options` and `SpannerDriver.cursor()` reject `lazy_begin=True`, while SQLSpec `SpannerAsyncConfig` / `SpannerAsyncDriver` still wrap sync drivers in `_SyncSpannerAsyncProxy` / `_ThreadedAsyncCursor` (`#470`)[^spanner-rw-tx][^sqlspec-spanner]. `SpannerEventQueueStore` and ADK Spanner stores silently ignore GoogleSQL `OPTIONS` clauses under `spangres` instead of raising (`#471`)[^sqlspec-spanner-events]. Spanner drivers lack `pipeline()` (`#472`).
- **Databricks (`#480`)**: `SyncDatabricksDriver` and `AsyncDatabricksDriver` lack `pipeline()` and `load_from_arrow` (`#480`)[^dbx-driver].

### 1.2 Chapter Dependencies

`ch05-duckdb-sqlite-bigquery-spanner-databricks` is an independent root (`depends_on_chapters: []`). Downstream chapters `ch06` (`#542` Databricks), `ch07` (`#486`, `#538` BigQuery/Spanner TLS and error transience), `ch08` (DuckDB queue backend), `ch09` (SQLSpec adapter parity), and `ch12` (docs/packaging) depend on `ch05`.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **`R5.1` (`#464`, `ch05:t01`)**: Decode DuckDB `TIMESTAMP` (naive `datetime` for `TIMESTAMP`, UTC-aware `datetime` for `TIMESTAMPTZ`, handling `TIMESTAMP_S`/`TIMESTAMP_MS`/`TIMESTAMP_NS` and negative pre-1970 values cleanly) and `UUID` columns (`uuid.UUID`), and retry `httpfs` calls once after 401/403 dynamic-secret refresh[^duck-values][^duck-exec][^duck-driver].
- **`R5.2` (`#465`, `ch05:t02`, `ch05:t03`)**: Add a low-allocation bound point-select path in `vertebra-duckdb` (`inner.rs`, `client.rs`, `_duckdb.pyi`) and wire it into `SyncDuckDBDriver` and `AsyncDuckDBDriver` (`select_one`, `select_one_or_none`, `select_value`)[^duck-driver].
- **`R5.3` (`#466`, `ch05:t04`, `ch05:t05`)**: Enable URI mode (`SQLITE_OPEN_URI`) and skip incompatible WAL pragmas for shared in-memory SQLite URIs across pooled workers. Reset statement state cleanly on cancelled fetches, and honor explicit Arrow schema hints in `execute_select_to_arrow` and SQLite drivers[^sqlite-config][^sqlite-worker][^sqlite-arrow].
- **`R5.4` (`#467`, `ch05:t06`, `ch05:t07`)**: Add session transaction lifecycle (`begin()`, `commit()`, `rollback()`, with clear `NotSupportedError` when a mode cannot support transactions) on Databricks drivers, and enable DB-API `autocommit=False`, `begin()`, `commit()`, and `rollback()` across BigQuery, Spanner, and Databricks[^dbapi-sync][^dbx-driver].
- **`R5.5` (`#541` BigQuery, `ch05:t08`)**: Add bounded exponential backoff and poll caps to `collect_query_response_pages`, replace silent lossy fallbacks in `vertebra-bigquery/src/codec.rs` with typed errors, promote `BEGIN TRANSACTION` multi-statement scripts in `requires_jobs_insert_sql`, and parse nested `ARRAY`/`STRUCT`/`RANGE` `{parameterType, parameterValue}` parameters[^bq-client][^bq-codec].
- **`R5.6` (`#468`, `ch05:t09`, `ch05:t10`)**: Expose `create_session: bool = False` on `SyncBigQueryCursor`/`AsyncBigQueryCursor` and BigQuery drivers, and propagate SQLSpec tenant settings in BigQuery session mode when `session_enabled=True`[^bq-driver][^sqlspec-bq].
- **`R5.7` (`#469`, `ch05:t11`)**: Implement `SyncBigQueryDriver.pipeline()` and `AsyncBigQueryDriver.pipeline()` (`SyncBigQueryPipeline` / `AsyncBigQueryPipeline`) executing queued statements in order[^bq-driver].
- **`R5.8` (`#541` Spanner, `ch05:t12`)**: Classify Spanner `WITH ... INSERT/UPDATE/DELETE` CTE DML as `StatementKind::Dml` in `vertebra-spanner/src/cursor.rs` and await/propagate Arrow producer errors in `client.rs`[^spanner-cursor].
- **`R5.9` (`#470`, `ch05:t13`, `ch05:t14`, `ch05:t15`)**: Support `lazy_begin` on Spanner transaction cursors via inline `TransactionSelector::Begin` on the first statement, expose it across `_spanner.pyi` and Spanner drivers/transactions, and remove thread-pool proxy wrapping for native `AsyncSpannerDriver` paths in SQLSpec `SpannerAsyncDriver` / `SpannerAsyncConfig`[^spanner-rw-tx][^sqlspec-spanner].
- **`R5.10` (`#471`, `ch05:t16`)**: Raise `ImproperConfigurationError` when GoogleSQL-only `OPTIONS (...)` configuration (`table_options`, `index_options`, `session_table_options`, `events_table_options`, `memory_table_options`, `expires_index_options`) is supplied for `spangres` in `SpannerEventQueueStore` and ADK Spanner stores[^sqlspec-spanner-events].
- **`R5.11` (`#472`, `ch05:t17`)**: Implement `SyncSpannerDriver.pipeline()` and `AsyncSpannerDriver.pipeline()`, using `execute_batch_dml` for consecutive DML statements inside a `ReadWrite` transaction[^spanner-rw-tx].
- **`R5.12` (`#480`, `ch05:t18`)**: Implement `pipeline()` and `load_from_arrow` on `SyncDatabricksDriver` and `AsyncDatabricksDriver` via batched parameterized writes/staging[^dbx-driver].

### Non-Goals

- Do not update `.agents/bundles/knowledge/**` limitation files, `AGENTS.md`, or `CHANGELOG.md` in `ch05`; `ch12-packaging-and-docs` (`#529`) updates shared docs after all code chapters land.
- Do not modify `src/rs/vertebra-databricks/src/thrift_fetch.rs` or `thrift_proto.rs` (owned by `ch06` `#542`).
- Do not add standalone `test_*remediation*.py` or `test_*audit*.py` files; extend canonical test suites under `src/py/tests/unit/db/` and `src/py/tests/unit/extensions/sqlspec/adapters/`.
- Do not require live BigQuery, Spanner, or Databricks cloud warehouses in unit suites; verify wire payloads, state machines, and retries using test doubles and local HTTP/gRPC harnesses.

### Failure Modes & Invariants

- **Infinite auth retry loops (`#464`)**: `_wrap_secret_call` in `duckdb/driver.py` must attempt at most one credential refresh + retry per driver call (`retried` flag), propagating the second failure unchanged with any refresh note attached.
- **Stubtest parity (`#465`, `#466`, `#468`, `#470`)**: Any added or changed method/parameter in `vertebra._duckdb`, `vertebra._sqlite`, `vertebra._bigquery`, or `vertebra._spanner` must update the matching `.pyi` stub so `make stubtest` passes.
- **Inline `lazy_begin` transaction capture (`#470`)**: On `lazy_begin=True`, the first `ExecuteSql`/`ExecuteBatchDml` carries `TransactionSelector::Begin`, records the server-returned `transaction.id` and `precommit_token` atomically under the transaction state lock, and rolls back safely if `commit()` or `rollback()` is called before or after first statement execution.
- **Backward compatibility for stateless BigQuery `tenant_id` (`#468`)**: When `session_enabled` is `False` (default), `BigQuerySyncDriver` / `BigQueryAsyncDriver` continue rejecting `tenant_id` with `NotSupportedError` so existing isolation guards remain intact.

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Depth, Locality, Adapter Count) |
| --- | --- | --- | --- |
| Spanner `lazy_begin` inline transactions (`#470`) | Add deferred `PendingBegin` mode directly inside `SpannerReadWriteTx` and `SyncSpannerCursor`/`AsyncSpannerCursor` (`rw_tx.rs`, `cursor.rs`) | (B) Issue eager `BeginTransaction` in Python `cursor(lazy_begin=True)`; (C) Create a separate `LazySpannerCursor` wrapper class | **Depth:** high (eliminates extra `BeginTransaction` RPC on first statement); **Locality:** 3 Rust files plus Python driver/stub; **Adapters:** `0` wrapper classes. |
| DB-API transactions for cloud engines (`#467`) | Enable `autocommit=False` in `_BaseDBAPIConnection`, add `begin`/`commit`/`rollback` on `DatabricksDriver` with explicit `NotSupportedError` on unsupported modes, and route unpinned cursors via `begin()`/`lazy_begin` | (B) Emulate client-side rollback logs in Python; (C) Leave `requires_statement_autocommit = True` on all three | **Depth:** high (reuses native BigQuery session TX and Spanner RW TX directly); **Locality:** 5 Python files; **Adapters:** `0` new abstraction layers. |
| Driver `pipeline()` on BigQuery, Spanner, Databricks (`#469`, `#472`, `#480`) | Per-engine `pipeline.py` matching existing `Sync*Pipeline` / `Async*Pipeline` contracts (`execute`, `select`, `results`), coalescing Spanner DML into `execute_batch_dml` | (B) Generic fallback wrapper on `CommonDriverMixin` ignoring `execute_batch_dml`; (C) Synchronous-only pipelines | **Depth:** high (Spanner batches DML into one RPC while preserving FIFO results); **Locality:** 1 `pipeline.py` + `driver.py` per engine; **Adapters:** `0` cross-engine shims. |

## 3. Documentation & OKF Knowledge Plan

Checklist status: `[0/4 deferred to ch12]`

| Target | Planned Update | Owning Chapter |
| --- | --- | --- |
| `.agents/bundles/knowledge/domains/data/sqlite-limitations.md` | Remove resolved `#466` caveats (shared in-memory URI/WAL pragma, Arrow schema hints, cancelled fetch reset) | `ch12-packaging-and-docs` |
| `.agents/bundles/knowledge/domains/data/database-driver-limitations.md` | Update DuckDB `TIMESTAMP`/`UUID`/`httpfs` retry (`#464`), point-select (`#465`), Spanner `lazy_begin` (`#470`), and `pipeline()` support (`#469`, `#472`, `#480`) | `ch12-packaging-and-docs` |
| `.agents/bundles/knowledge/domains/data/rust-driver-crate-limitations.md` | Remove resolved `#541` BigQuery polling/codec/`BEGIN TRANSACTION`/nested-param and Spanner CTE DML/Arrow-producer findings | `ch12-packaging-and-docs` |
| `.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md` & `shm-broker-limitations.md` | Update DB-API `autocommit=False` (`#467`), BigQuery session tenant settings (`#468`), Spanner native async SQLSpec (`#470`), and Spangres `OPTIONS` erroring (`#471`) | `ch12-packaging-and-docs` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issue | Task ID | Primary Files | Primary Verification |
| --- | --- | --- | --- | --- |
| `R5.1` DuckDB `TIMESTAMP`/`UUID` & `httpfs` retry | `#464` | `ch05:t01` | `vertebra-duckdb/src/{values,exec,inner,cursor,wire_encode,client}.rs`, `duckdb/driver.py` | `make dev-ext EXT=duckdb && uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb/test_cursor.py src/py/tests/unit/db/adapters/duckdb/test_driver.py src/py/tests/unit/db/adapters/duckdb/test_gcs_auth.py -q --tb=short` |
| `R5.2` DuckDB native bound point select | `#465` | `ch05:t02` | `vertebra-duckdb/src/{inner,client}.rs`, `_duckdb.pyi` | `make dev-ext EXT=duckdb && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-duckdb && uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb/test_cursor.py -q --tb=short` |
| `R5.2` DuckDB driver bound point select | `#465` | `ch05:t03` | `duckdb/driver.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb/test_driver.py -q --tb=short` |
| `R5.3` SQLite shared memory, cancel reset, Arrow schema | `#466` | `ch05:t04` | `vertebra-sqlite/src/{config,worker,arrow_bridge}.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sqlite && make dev-ext EXT=sqlite && uv run --no-sync pytest src/py/tests/unit/db/adapters/sqlite/test_config.py src/py/tests/unit/db/adapters/sqlite/test_cursor.py -q --tb=short` |
| `R5.3` SQLite Arrow schema hints driver/stub | `#466` | `ch05:t05` | `vertebra-sqlite/src/client.rs`, `_sqlite.pyi`, `sqlite/driver.py` | `make sqlite-test` |
| `R5.4` Databricks session transaction lifecycle | `#467` | `ch05:t06` | `databricks/{config,driver}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/databricks/test_config.py src/py/tests/unit/db/adapters/databricks/test_driver.py -q --tb=short` |
| `R5.4` DB-API transactions on BQ, Spanner, Databricks | `#467` | `ch05:t07` | `dbapi/{_sync,_async}.py`, `{bigquery,spanner}/config.py` | `uv run --no-sync pytest src/py/tests/unit/db/dbapi/test_dbapi.py -q --tb=short` |
| `R5.5` BigQuery polling backoff, strict codec, nested params | `#541` | `ch05:t08` | `vertebra-bigquery/src/{client,codec,lib}.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-bigquery && make dev-ext EXT=bigquery && uv run --no-sync pytest src/py/tests/unit/db/adapters/bigquery/test_cursor.py -q --tb=short` |
| `R5.6` BigQuery `create_session` native cursor option | `#468` | `ch05:t09` | `vertebra-bigquery/src/{cursor,lib}.rs`, `_bigquery.pyi` | `make dev-ext EXT=bigquery && uv run --no-sync pytest src/py/tests/unit/db/adapters/bigquery/test_cursor.py -q --tb=short` |
| `R5.6` BigQuery driver `create_session` & tenant session | `#468` | `ch05:t10` | `bigquery/driver.py`, `sqlspec/adapters/bigquery/{_typing,config,driver}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/bigquery/test_driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py -q --tb=short` |
| `R5.7` BigQuery `pipeline()` | `#469` | `ch05:t11` | `bigquery/{pipeline,driver,__init__}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/bigquery/test_driver.py -q --tb=short` |
| `R5.8` Spanner CTE DML & Arrow producer await | `#541` | `ch05:t12` | `vertebra-spanner/src/{cursor,client}.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-spanner && make dev-ext EXT=spanner && uv run --no-sync pytest src/py/tests/unit/db/adapters/spanner/test_cursor.py -q --tb=short` |
| `R5.9` Spanner `lazy_begin` Rust inline TX | `#470` | `ch05:t13` | `vertebra-spanner/src/{rw_tx,cursor,py_client}.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-spanner && make dev-ext EXT=spanner && uv run --no-sync pytest src/py/tests/unit/db/adapters/spanner/test_cursor.py -q --tb=short` |
| `R5.9` Spanner `lazy_begin` Python drivers & stubs | `#470` | `ch05:t14` | `_spanner.pyi`, `spanner/{driver,transactions}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/spanner/test_driver.py src/py/tests/unit/db/adapters/spanner/test_transactions.py -q --tb=short` |
| `R5.9` Native async SQLSpec Spanner driver | `#470` | `ch05:t15` | `sqlspec/adapters/spanner/{config,driver,_typing}.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py -q --tb=short` |
| `R5.10` Raise on `OPTIONS` in Spangres | `#471` | `ch05:t16` | `sqlspec/adapters/spanner/{events,adk/session,adk/memory}.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_adk_events.py -q --tb=short` |
| `R5.11` Spanner `pipeline()` | `#472` | `ch05:t17` | `spanner/{pipeline,driver,__init__}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/spanner/test_driver.py -q --tb=short` |
| `R5.12` Databricks `pipeline()` & `load_from_arrow` | `#480` | `ch05:t18` | `databricks/{pipeline,driver,__init__}.py` | `make databricks-test` |

## 5. Implementation Plan

- [x] [09acc1c] `ch05:t01` — Fix DuckDB `TIMESTAMP`/`UUID` result types and `httpfs` 401/403 retry (`#464`, `tasks/t01-duckdb-timestamp-uuid-httpfs-retry.md`)
- [x] [09acc1c] `ch05:t02` — Add bound point-select fast path in `vertebra-duckdb` (`#465`, `tasks/t02-duckdb-native-bound-point-select.md`)
- [x] [09acc1c] `ch05:t03` — Wire bound point-select fast path into DuckDB Python drivers (`#465`, `tasks/t03-duckdb-driver-bound-point-select.md`)
- [x] [15243f6] `ch05:t04` — Fix SQLite shared in-memory URI mode, cancelled fetch reset, and Rust Arrow schema hints (`#466`, `tasks/t04-sqlite-shared-mem-cancel-arrow-rust.md`)
- [x] [15243f6] `ch05:t05` — Expose SQLite Arrow schema hints on client, stub, and drivers (`#466`, `tasks/t05-sqlite-arrow-schema-hints-driver.md`)
- [x] [15243f6] `ch05:t06` — Add Databricks session transaction lifecycle and clear mode errors (`#467`, `tasks/t06-databricks-session-transactions.md`)
- [x] [09acc1c] `ch05:t07` — Enable DB-API `autocommit=False`, `begin()`, `commit()`, `rollback()` on BigQuery, Spanner, and Databricks (`#467`, `tasks/t07-dbapi-cloud-transactions.md`)
- [x] [15243f6] `ch05:t08` — Add BigQuery polling backoff, strict codec decoding, `BEGIN TRANSACTION` promotion, and nested params (`#541`, `tasks/t08-bigquery-polling-codec-nested-params.md`)
- [x] [15243f6] `ch05:t09` — Expose `create_session` option on native BigQuery cursors (`#468`, `tasks/t09-bigquery-cursor-create-session.md`)
- [x] [15243f6] `ch05:t10` — Wire `create_session` on BigQuery drivers and tenant settings in SQLSpec session mode (`#468`, `tasks/t10-bigquery-driver-session-tenant.md`)
- [x] [15243f6] `ch05:t11` — Implement `SyncBigQueryDriver.pipeline()` and `AsyncBigQueryDriver.pipeline()` (`#469`, `tasks/t11-bigquery-pipeline.md`)
- [x] [15243f6] `ch05:t12` — Classify Spanner `WITH` CTE DML and await Arrow producer errors (`#541`, `tasks/t12-spanner-cte-dml-arrow-producer.md`)
- [x] [15243f6] `ch05:t13` — Implement inline `lazy_begin` transactions in `vertebra-spanner` (`#470`, `tasks/t13-spanner-lazy-begin-rust.md`)
- [x] [15243f6] `ch05:t14` — Expose `lazy_begin` on Spanner drivers, transactions, and `_spanner.pyi` (`#470`, `tasks/t14-spanner-lazy-begin-driver.md`)
- [x] [09acc1c] `ch05:t15` — Remove thread-pool wrapping for native async SQLSpec Spanner driver (`#470`, `tasks/t15-spanner-sqlspec-native-async.md`)
- [x] [15243f6] `ch05:t16` — Raise on GoogleSQL-only `OPTIONS` clauses in Spangres (`#471`, `tasks/t16-spangres-reject-options.md`)
- [x] [09acc1c] `ch05:t17` — Implement `SyncSpannerDriver.pipeline()` and `AsyncSpannerDriver.pipeline()` (`#472`, `tasks/t17-spanner-pipeline.md`)
- [x] [15243f6] `ch05:t18` — Implement Databricks `pipeline()` and `load_from_arrow` (`#480`, `tasks/t18-databricks-pipeline-load-arrow.md`)

### Chapter Verification Command

```bash
make dev-ext EXT=duckdb && make dev-ext EXT=sqlite && make dev-ext EXT=bigquery && make dev-ext EXT=spanner && make duckdb-test && make sqlite-test && make databricks-test && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-bigquery && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-spanner && uv run --no-sync pytest src/py/tests/unit/db/dbapi/test_dbapi.py src/py/tests/unit/db/adapters/bigquery/ src/py/tests/unit/db/adapters/spanner/ src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_adk_events.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

Chapter `ch05-duckdb-sqlite-bigquery-spanner-databricks` is fully specified (`planning_status: complete`, 18 tasks `ch05:t01`–`ch05:t18`, `state: planned`). Ready entry tasks are `t01`, `t04`, `t06`, `t08`, `t12`, and `t16`; all shared files and test modules are serialized cleanly via `depends_on`.
