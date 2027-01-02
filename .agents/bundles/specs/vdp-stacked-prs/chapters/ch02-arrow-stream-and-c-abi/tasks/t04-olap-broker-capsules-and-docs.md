---
type: Task
id: "ch02:t04"
chapter_id: ch02-arrow-stream-and-c-abi
title: "Add BigQuery, Databricks, and DuckDB streaming broker parity and sync OKF docs"
description: "Implement BrokerDialect, GenericBrokerEngine, and broker_engine_capsule() for vertebra-bigquery and vertebra-databricks, add select_arrow_ipc paging on DuckDBBrokerDialect, register bigquery and databricks in Python BrokerEngineDiscovery and BaseBrokerTransport, and update OKF docs."
status: stable
state: completed
priority: P2
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch02:t01"
  - "ch02:t03"
read_set:
  - crates/vertebra-db/src/broker_state.rs
  - crates/vertebra-db/src/broker_capsule.rs
  - crates/vertebra-duckdb/src/broker.rs
  - crates/vertebra-bigquery/Cargo.toml
  - crates/vertebra-bigquery/src/lib.rs
  - crates/vertebra-bigquery/src/client.rs
  - crates/vertebra-bigquery/src/codec.rs
  - crates/vertebra-bigquery/src/errors.rs
  - crates/vertebra-databricks/Cargo.toml
  - crates/vertebra-databricks/src/lib.rs
  - crates/vertebra-databricks/src/client.rs
  - crates/vertebra-databricks/src/errors.rs
  - python/vertebra/extensions/broker/engines.py
  - python/vertebra/extensions/broker/transport.py
  - python/vertebra/db/adapters/bigquery/_native.pyi
  - python/vertebra/db/adapters/databricks/_native.pyi
  - tests/unit/extensions/broker/test_shm_broker.py
  - tests/unit/extensions/broker/test_transport.py
  - .agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
  - .agents/bundles/knowledge/domains/data/broker-and-shm-leases.md
files:
  - crates/vertebra-duckdb/src/broker.rs
  - crates/vertebra-bigquery/Cargo.toml
  - crates/vertebra-bigquery/src/broker.rs
  - crates/vertebra-bigquery/src/lib.rs
  - crates/vertebra-databricks/Cargo.toml
  - crates/vertebra-databricks/src/broker.rs
  - crates/vertebra-databricks/src/lib.rs
  - python/vertebra/extensions/broker/engines.py
  - python/vertebra/extensions/broker/transport.py
  - python/vertebra/db/adapters/bigquery/_native.pyi
  - python/vertebra/db/adapters/databricks/_native.pyi
  - .agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
  - .agents/bundles/knowledge/domains/data/broker-and-shm-leases.md
tests:
  - crates/vertebra-duckdb/src/broker.rs
  - crates/vertebra-bigquery/src/broker.rs
  - crates/vertebra-databricks/src/broker.rs
  - tests/unit/extensions/broker/test_shm_broker.py
  - tests/unit/extensions/broker/test_transport.py
estimated_loc: 760
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "5ce076f30"
last_verified_at: "2027-01-02T01:45:00Z"
last_verified_commit: "5ce076f30"
verification_evidence: "Rust broker tests (BigQuery 7/7, Databricks 7/7, DuckDB 12/12), Python broker pytest (163/163), mypy.stubtest (3/3), ruff, mypy --platform linux, flow okf validate (190 files, 0 errors), make review-check"
sources:
  - id: db-broker-state
    resource: repo:crates/vertebra-db/src/broker_state.rs::BrokerDialect
    title: "BrokerDialect trait, GenericBrokerEngine, and split_ipc_into_pages"
  - id: db-broker-capsule
    resource: repo:crates/vertebra-db/src/broker_capsule.rs::new_broker_engine_pycapsule
    title: "Cross-cdylib BrokerEngineCapsule ABI constructor"
  - id: duckdb-broker
    resource: repo:crates/vertebra-duckdb/src/broker.rs
    title: "DuckDB broker dialect missing select_arrow_ipc paging"
  - id: bq-lib
    resource: repo:crates/vertebra-bigquery/src/lib.rs
    title: "BigQuery native extension exports"
  - id: dbx-lib
    resource: repo:crates/vertebra-databricks/src/lib.rs
    title: "Databricks native extension exports"
  - id: py-broker-engines
    resource: repo:python/vertebra/extensions/broker/engines.py::BrokerEngineDiscovery
    title: "BrokerEngineDiscovery ENGINE_MODULES tuple"
  - id: py-broker-transport
    resource: repo:python/vertebra/extensions/broker/transport.py::BaseBrokerTransport
    title: "BaseBrokerTransport dialect tag map and supported tag allowlist"
  - id: okf-drivers
    resource: repo:.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
    title: "OKF database drivers documentation"
  - id: okf-broker
    resource: repo:.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md
    title: "OKF SHM broker documentation"
tags:
  - broker
  - bigquery
  - databricks
  - duckdb
  - arrow
  - okf-docs
---

# `ch02:t04` — OLAP Broker Capsules (`BigQuery`, `Databricks`, `DuckDB` Paging) & OKF Docs

## Objective & Scope Boundary

Bring analytical OLAP engines (`BigQuery`, `Databricks`, and `DuckDB`) to full streaming `GenericBrokerEngine` / `BrokerEngineCapsule` parity, register `bigquery` and `databricks` in Python broker discovery and transport allowlists, and update the two owning OKF knowledge chapters.

- **In scope**: Implementing `select_arrow_ipc` paging on `DuckDBBrokerDialect`; adding `crates/vertebra-bigquery/src/broker.rs` (`DIALECT_TAG_BIGQUERY = 7`) and `crates/vertebra-databricks/src/broker.rs` (`DIALECT_TAG_DATABRICKS = 13`) with `BrokerDialect`, `GenericBrokerEngine`, `select_arrow_ipc`, and `#[cfg(feature = "pyo3")] broker_engine_capsule()`; updating `bigquery`/`databricks` `Cargo.toml`, `src/lib.rs`, and `_native.pyi`; updating `BrokerEngineDiscovery.ENGINE_MODULES` and `BaseBrokerTransport` (`_DIALECT_TAGS`, `_SUPPORTED_BROKER_DIALECT_TAGS`); updating `database-drivers-and-dialers.md` and `broker-and-shm-leases.md`.
- **Out of scope**: Adding `BrokerEngineCapsule` for MongoDB, Spanner, Redis, or Valkey, or modifying BigQuery Storage Read backpressure (`ch10`).

## Bounded Read Manifest

- Shared broker framework: `crates/vertebra-db/src/broker_state.rs`[^db-broker-state], `crates/vertebra-db/src/broker_capsule.rs`[^db-broker-capsule].
- OLAP crates: `crates/vertebra-duckdb/src/broker.rs`[^duckdb-broker], `crates/vertebra-bigquery/{Cargo.toml,src/lib.rs,src/client.rs,src/codec.rs,src/errors.rs}`[^bq-lib], `crates/vertebra-databricks/{Cargo.toml,src/lib.rs,src/client.rs,src/errors.rs}`[^dbx-lib].
- Python broker & stubs: `python/vertebra/extensions/broker/{engines.py,transport.py}`[^py-broker-engines][^py-broker-transport], `python/vertebra/db/adapters/{bigquery,databricks}/_native.pyi`, `tests/unit/extensions/broker/{test_shm_broker.py,test_transport.py}`.
- OKF docs: `.agents/bundles/knowledge/domains/data/{database-drivers-and-dialers.md,broker-and-shm-leases.md}`[^okf-drivers][^okf-broker].

## Symbol & Signature Contracts

### DuckDB `select_arrow_ipc` Paging (`crates/vertebra-duckdb/src/broker.rs`)
- Implement `BrokerDialect::select_arrow_ipc(&self, pool, conn, req) -> Result<Option<BrokerArrowResult>, DuckDBClientError>` on `DuckDBBrokerDialect`:
  - Return `Ok(None)` when `req.chunk_rows == 0` or `!sql_returns_rows(sql)`.
  - Execute the query on the pinned `DuckPinnedConn` (when `conn.is_some()`) or unpinned `pool.inner`, collect/stream `RecordBatch`es into `BrokerArrowPage` entries capped at `req.chunk_rows` rows per page (using `split_ipc_into_pages` or direct `RecordBatch::slice` + `StreamWriter`), and return `Ok(Some(BrokerArrowResult { columns, pages }))` with exact column names preserved.

### BigQuery Broker (`crates/vertebra-bigquery/src/broker.rs`)
- Enable `"broker"` and `"runtime"` on `vertebra-db` in `crates/vertebra-bigquery/Cargo.toml`.
- Define `BigQueryBrokerDialect` (`DIALECT_TAG_BIGQUERY = 7`, `dialect_name() = "bigquery"`, `PlaceholderStyle::QuestionMark`, `supports_named_params() = true`), `BigQueryBrokerBackend` wrapping `GenericBrokerEngine<BigQueryBrokerDialect>`, DSN parser (`bigquery://<project>[/<dataset>][?...]`, validating non-empty project and rejecting invalid schemes), `execute_unpinned`, `select_arrow_ipc` (returning `chunk_rows`-paged `BrokerArrowResult` via `split_ipc_into_pages` / `BigQueryArrowStream`), `classify_error`, and `#[cfg(feature = "pyo3")] pub fn broker_engine_capsule(py: Python<'_>) -> PyResult<Bound<'_, PyCapsule>>`.
- Export `broker_engine_capsule` from `crates/vertebra-bigquery/src/lib.rs` (in `#[pymodule]` + `__all__`) and declare `def broker_engine_capsule() -> object: ...` in `python/vertebra/db/adapters/bigquery/_native.pyi`.

### Databricks Broker (`crates/vertebra-databricks/src/broker.rs`)
- Enable `"broker"` and `"runtime"` on `vertebra-db` in `crates/vertebra-databricks/Cargo.toml`.
- Define `DatabricksBrokerDialect` (`DIALECT_TAG_DATABRICKS = 13`, `dialect_name() = "databricks"`, `PlaceholderStyle::QuestionMark`), `DatabricksBrokerBackend` wrapping `GenericBrokerEngine<DatabricksBrokerDialect>`, DSN parser (`databricks://...` extracting host/http_path/warehouse/catalog/schema/token safely and rejecting malformed schemes), `execute_unpinned`, `select_arrow_ipc` (streaming `DatabricksArrowStream` / Arrow IPC chunks paged to `req.chunk_rows`), `cancel_request` wired to statement cancel, `classify_error`, and `#[cfg(feature = "pyo3")] pub fn broker_engine_capsule(py: Python<'_>) -> PyResult<Bound<'_, PyCapsule>>`.
- Export `broker_engine_capsule` from `crates/vertebra-databricks/src/lib.rs` (in `#[pymodule]` + `__all__`) and declare `def broker_engine_capsule() -> object: ...` in `python/vertebra/db/adapters/databricks/_native.pyi`.

### Python Broker Discovery & Transport Allowlist
- `python/vertebra/extensions/broker/engines.py::BrokerEngineDiscovery.ENGINE_MODULES`: add `"vertebra.db.adapters.bigquery._native"` and `"vertebra.db.adapters.databricks._native"` (joining the existing 8 including `duckdb`, for 10 total).
- `python/vertebra/extensions/broker/transport.py::BaseBrokerTransport`:
  - Add `"databricks": 13` and `"mongodb": 14` to `_DIALECT_TAGS` (`"bigquery": 7` and `"duckdb": 6` already exist).
  - Add `7` and `13` to `_SUPPORTED_BROKER_DIALECT_TAGS` (`frozenset({1, 2, 3, 4, 5, 6, 7, 13, 15, 16})`).

### OKF Knowledge Updates
- Update `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` in present tense with `ArrowStreamSource`, `ArrowStreamBlockingReader`, and `arrow_c_abi` (pure-Rust Arrow C Data Interface and raw IPC `Bytes`).
- Update `.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md` in present tense for 10 `BrokerEngineCapsule` backends (`bigquery = 7`, `databricks = 13`, `duckdb = 6` paged `select_arrow_ipc`) and `DIALECT_TAG_DATABRICKS = 13` / `DIALECT_TAG_MONGODB = 14`.

## Edge Cases & Error Semantics

- **Stateless/Non-Pinned OLAP Transactions**: BigQuery and Databricks SQL Statement APIs execute unpinned or session-scoped queries; `BrokerPinnedOp::Savepoint` / unsupported multi-statement transaction ops must fail clearly with `NotSupportedError` (never silently succeeding).
- **Empty Result Set Paging**: When `select_arrow_ipc` runs on a 0-row SELECT with `chunk_rows > 0`, `BrokerArrowResult` must still preserve `columns` and return one valid empty Arrow IPC page (matching `split_ipc_into_pages`).
- **Invalid DSNs**: `BigQueryBrokerDialect::open_pool` and `DatabricksBrokerDialect::open_pool` must reject empty strings, NUL bytes, unknown schemes, and `max_size == 0` with descriptive errors before creating network clients.
- **Stubtest & Pure-Rust Safety**: `BigQueryBrokerBackend` and `DatabricksBrokerBackend` compile with `--no-default-features` (no `pyo3`), while `broker_engine_capsule` is `#[cfg(feature = "pyo3")]`-gated and mirrored in `_native.pyi` and `__all__`.

## Public-Seam Test Blueprint

- `crates/vertebra-duckdb/src/broker.rs`: test `select_arrow_ipc` paging (`chunk_rows = 2` over 5 rows yields 3 pages `[2, 2, 1]` with non-empty `columns`, plus 0-row query preserving schema/columns, on both unpinned and pinned connections).
- `crates/vertebra-bigquery/src/broker.rs`: test `DIALECT_TAG_BIGQUERY == 7`, DSN parsing (valid/invalid schemes), local mock REST server query + `select_arrow_ipc` paging (`chunk_rows = 2`), and error classification.
- `crates/vertebra-databricks/src/broker.rs`: test `DIALECT_TAG_DATABRICKS == 13`, DSN parsing (valid/invalid schemes), local mock REST server statement execution + `select_arrow_ipc` Arrow chunk paging + cancel, and error classification.
- `tests/unit/extensions/broker/test_shm_broker.py` & `tests/unit/extensions/broker/test_transport.py`: verify `BrokerEngineDiscovery.ENGINE_MODULES` includes `bigquery` and `databricks`, `register_installed()` registers tags `6`, `7`, and `13`, missing-module skip works, `BaseBrokerTransport._DIALECT_TAGS["databricks"] == 13` and `["mongodb"] == 14`, and DuckDB `stream_dbrpc(..., chunk_rows=2)` yields multiple Arrow pages.

## Verification

```bash
cargo test -p vertebra-duckdb -p vertebra-bigquery -p vertebra-databricks broker --quiet && cargo check -p vertebra-bigquery -p vertebra-databricks -p vertebra-duckdb --no-default-features --lib && uv run --no-sync pytest tests/unit/extensions/broker/test_shm_broker.py tests/unit/extensions/broker/test_transport.py -q --tb=short && flow okf validate --strict --json && make review-check
```

## Acceptance Criteria

- `DuckDBBrokerDialect::select_arrow_ipc` pages Arrow IPC results by `req.chunk_rows` with column names intact.
- `vertebra-bigquery` (`7`) and `vertebra-databricks` (`13`) implement `BrokerDialect`, `GenericBrokerEngine`, `select_arrow_ipc`, and `#[cfg(feature = "pyo3")] broker_engine_capsule()` with matching `_native.pyi` stubs.
- `BrokerEngineDiscovery.ENGINE_MODULES` registers `bigquery` and `databricks`, and `BaseBrokerTransport` accepts dialect tags `7` and `13` (plus `14` in `_DIALECT_TAGS`).
- `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` and `broker-and-shm-leases.md` pass strict OKF validation and `make review-check`.

## Notes & Discoveries

- `python/vertebra/extensions/broker/transport.py` enforces `BaseBrokerTransport._SUPPORTED_BROKER_DIALECT_TAGS` (`frozenset({1, 2, 3, 4, 5, 6, 15, 16})`) before dispatching DBRPC frames; adding `7` and `13` there alongside `engines.py` is mandatory for BigQuery and Databricks broker execution to work from Python.

[^db-broker-state]: `crates/vertebra-db/src/broker_state.rs::BrokerDialect` — `BrokerDialect` trait, `GenericBrokerEngine`, and `split_ipc_into_pages`.
[^db-broker-capsule]: `crates/vertebra-db/src/broker_capsule.rs::new_broker_engine_pycapsule` — Cross-cdylib `BrokerEngineCapsule` ABI constructor.
[^duckdb-broker]: `crates/vertebra-duckdb/src/broker.rs` — DuckDB broker dialect missing `select_arrow_ipc` paging.
[^bq-lib]: `crates/vertebra-bigquery/src/lib.rs` — BigQuery native extension exports.
[^dbx-lib]: `crates/vertebra-databricks/src/lib.rs` — Databricks native extension exports.
[^py-broker-engines]: `python/vertebra/extensions/broker/engines.py::BrokerEngineDiscovery` — `BrokerEngineDiscovery` `ENGINE_MODULES` tuple.
[^py-broker-transport]: `python/vertebra/extensions/broker/transport.py::BaseBrokerTransport` — `BaseBrokerTransport` dialect tag map and supported tag allowlist.
[^okf-drivers]: `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` — OKF database drivers documentation.
[^okf-broker]: `.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md` — OKF SHM broker documentation.
