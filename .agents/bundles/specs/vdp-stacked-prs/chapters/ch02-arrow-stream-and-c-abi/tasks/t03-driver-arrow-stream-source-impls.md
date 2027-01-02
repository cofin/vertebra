---
type: Task
id: "ch02:t03"
chapter_id: ch02-arrow-stream-and-c-abi
title: "Implement pure-Rust ArrowStreamSource across all 12 Arrow-capable drivers"
description: "Implement pure-Rust ArrowStreamSource adapters paired with CancelHandle across postgres, oracle, mssql, mysql, duckdb, sqlite, db2, sybase, bigquery, databricks, spanner, and mongodb."
status: stable
state: completed
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch02:t01"
  - "ch01:t03"
read_set:
  - crates/vertebra-postgres/src/portal/arrow_stream.rs
  - crates/vertebra-oracle/src/arrow.rs
  - crates/vertebra-mssql/src/arrow_export.rs
  - crates/vertebra-mysql/src/arrow_ipc.rs
  - crates/vertebra-duckdb/src/exec.rs
  - crates/vertebra-duckdb/src/inner.rs
  - crates/vertebra-sqlite/src/arrow_bridge.rs
  - crates/vertebra-db2/src/arrow_export.rs
  - crates/vertebra-sybase/src/arrow_export.rs
  - crates/vertebra-bigquery/src/arrow_ipc.rs
  - crates/vertebra-databricks/src/arrow_ipc.rs
  - crates/vertebra-spanner/src/arrow_ipc.rs
  - crates/vertebra-mongodb/Cargo.toml
  - crates/vertebra-mongodb/src/arrow_export.rs
files:
  - crates/vertebra-postgres/src/portal/arrow_stream.rs
  - crates/vertebra-postgres/src/lib.rs
  - crates/vertebra-oracle/src/arrow.rs
  - crates/vertebra-oracle/src/lib.rs
  - crates/vertebra-mssql/src/arrow_export.rs
  - crates/vertebra-mssql/src/lib.rs
  - crates/vertebra-mysql/src/arrow_ipc.rs
  - crates/vertebra-mysql/src/lib.rs
  - crates/vertebra-duckdb/src/exec.rs
  - crates/vertebra-duckdb/src/lib.rs
  - crates/vertebra-sqlite/src/arrow_bridge.rs
  - crates/vertebra-sqlite/src/lib.rs
  - crates/vertebra-db2/src/arrow_export.rs
  - crates/vertebra-db2/src/lib.rs
  - crates/vertebra-sybase/src/arrow_export.rs
  - crates/vertebra-sybase/src/lib.rs
  - crates/vertebra-bigquery/src/arrow_ipc.rs
  - crates/vertebra-bigquery/src/lib.rs
  - crates/vertebra-databricks/src/arrow_ipc.rs
  - crates/vertebra-databricks/src/lib.rs
  - crates/vertebra-spanner/src/arrow_ipc.rs
  - crates/vertebra-spanner/src/lib.rs
  - crates/vertebra-mongodb/Cargo.toml
  - crates/vertebra-mongodb/src/arrow_export.rs
  - crates/vertebra-mongodb/src/lib.rs
tests:
  - crates/vertebra-postgres/src/portal/arrow_stream.rs
  - crates/vertebra-oracle/src/arrow.rs
  - crates/vertebra-mssql/src/arrow_export.rs
  - crates/vertebra-mysql/src/arrow_ipc.rs
  - crates/vertebra-duckdb/src/exec.rs
  - crates/vertebra-sqlite/src/arrow_bridge.rs
  - crates/vertebra-db2/src/arrow_export.rs
  - crates/vertebra-sybase/src/arrow_export.rs
  - crates/vertebra-bigquery/src/arrow_ipc.rs
  - crates/vertebra-databricks/src/arrow_ipc.rs
  - crates/vertebra-spanner/src/arrow_ipc.rs
  - crates/vertebra-mongodb/src/arrow_export.rs
estimated_loc: 780
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "bf14b94e5"
last_verified_at: "2027-01-02T01:45:00Z"
last_verified_commit: "bf14b94e5"
verification_evidence: "All 12 Arrow driver crates passed cargo check (--no-default-features + default), cargo clippy -D warnings, and 41/41 pure-Rust arrow_stream unit tests"
sources:
  - id: pg-arrow-stream
    resource: repo:crates/vertebra-postgres/src/portal/arrow_stream.rs::ArrowPortalStream
    title: "PostgreSQL bounded Arrow portal stream"
  - id: ora-arrow
    resource: repo:crates/vertebra-oracle/src/arrow.rs
    title: "Oracle Arrow RecordBatch builder and SHM exporter"
  - id: mssql-arrow
    resource: repo:crates/vertebra-mssql/src/arrow_export.rs::rows_to_record_batch
    title: "MSSQL TDS-to-Arrow batch exporter"
  - id: mysql-arrow
    resource: repo:crates/vertebra-mysql/src/arrow_ipc.rs
    title: "MySQL Arrow IPC batch serializer"
  - id: duckdb-exec
    resource: repo:crates/vertebra-duckdb/src/exec.rs
    title: "DuckDB RecordBatch execution and rechunking"
  - id: sqlite-arrow
    resource: repo:crates/vertebra-sqlite/src/arrow_bridge.rs
    title: "SQLite Arrow batch bridge"
  - id: db2-arrow
    resource: repo:crates/vertebra-db2/src/arrow_export.rs
    title: "Db2 streaming Arrow RecordBatch exporter"
  - id: sybase-arrow
    resource: repo:crates/vertebra-sybase/src/arrow_export.rs::SybaseArrowStreamExporter
    title: "Sybase streaming Arrow exporter"
  - id: bq-arrow
    resource: repo:crates/vertebra-bigquery/src/arrow_ipc.rs
    title: "BigQuery Arrow IPC stream planner"
  - id: dbx-arrow
    resource: repo:crates/vertebra-databricks/src/arrow_ipc.rs
    title: "Databricks LZ4_FRAME and Arrow IPC stream bridge"
  - id: spanner-arrow
    resource: repo:crates/vertebra-spanner/src/arrow_ipc.rs
    title: "Spanner Arrow IPC exporter"
  - id: mongo-cargo
    resource: repo:crates/vertebra-mongodb/Cargo.toml
    title: "MongoDB crate manifest enabling vertebra-db/arrow-ffi"
tags:
  - arrow
  - streaming
  - drivers
  - pure-rust
---

# `ch02:t03` — Implement `ArrowStreamSource` Across All 12 Arrow-Capable Drivers

## Objective & Scope Boundary

Expose a uniform pure-Rust `vertebra_db::ArrowStreamSource` implementation across every Arrow-capable Rust driver crate so downstream wire protocols, HTTP streaming, and lakehouse engines consume `RecordBatch` streams identically without `pyo3`.

- **In scope**: Enabling `vertebra-db/arrow-ffi` in `crates/vertebra-mongodb/Cargo.toml`; implementing and publicly exporting a pure-Rust `ArrowStreamSource` type (paired with each engine's native `CancelHandle` where supported) in all 12 Arrow-capable driver crates; adding pure-Rust unit tests in each crate.
- **Out of scope**: BigQuery Storage Read backpressured channel rewrite (`ch10`), MSSQL typed `Decimal128`/`Time64`/`UUID` changes (`ch11`), or `vertebra-redis`/`vertebra-valkey` (non-Arrow KV stores).

## Bounded Read Manifest

- `crates/vertebra-postgres/src/portal/arrow_stream.rs`[^pg-arrow-stream]
- `crates/vertebra-oracle/src/arrow.rs`[^ora-arrow], `crates/vertebra-mssql/src/arrow_export.rs`[^mssql-arrow], `crates/vertebra-mysql/src/arrow_ipc.rs`[^mysql-arrow]
- `crates/vertebra-duckdb/src/exec.rs`[^duckdb-exec], `crates/vertebra-duckdb/src/inner.rs`, `crates/vertebra-sqlite/src/arrow_bridge.rs`[^sqlite-arrow]
- `crates/vertebra-db2/src/arrow_export.rs`[^db2-arrow], `crates/vertebra-sybase/src/arrow_export.rs`[^sybase-arrow]
- `crates/vertebra-bigquery/src/arrow_ipc.rs`[^bq-arrow], `crates/vertebra-databricks/src/arrow_ipc.rs`[^dbx-arrow], `crates/vertebra-spanner/src/arrow_ipc.rs`[^spanner-arrow]
- `crates/vertebra-mongodb/Cargo.toml`[^mongo-cargo], `crates/vertebra-mongodb/src/arrow_export.rs`

## Contracts & Edge Cases

- **Uniform Trait Contract**: Every driver implements `vertebra_db::ArrowStreamSource` (defined in [`spec.md`](../spec.md) §2.2) unconditionally (outside `#[cfg(feature = "pyo3")]`) and exports its concrete stream struct at crate root (`src/lib.rs`).
- **Driver Matrix (12 Crates)**:
  - `vertebra-postgres`: `PostgresArrowStream` wrapping `ArrowPortalStream` (adding a pure-Rust `next_record_batch` helper so batches stream directly from the PostgreSQL portal without SHM round-trip, exposing the session `CancelHandle`).
  - `vertebra-oracle`: `OracleArrowStream` backed by bounded chunked `RecordBatch` streaming / `ChannelArrowStreamSource` wired to Oracle's break handle (`CancelHandle`).
  - `vertebra-mssql`: `MssqlArrowStream` streaming `RecordBatch` chunks built via `rows_to_record_batch` paired with MSSQL cancellation.
  - `vertebra-mysql`: `MySQLArrowStream` streaming chunked `RecordBatch`es from MySQL result rows paired with query cancel.
  - `vertebra-duckdb`: `DuckDBArrowStream` streaming bounded `RecordBatch` chunks from `DuckDBInner` / `exec.rs` wired to `duckdb::InterruptHandle` (`CancelHandle`).
  - `vertebra-sqlite`: `SqliteArrowStream` streaming chunked `RecordBatch`es from SQLite rows wired to `rusqlite::InterruptHandle` (`CancelHandle`).
  - `vertebra-db2`: `Db2ArrowStream` streaming bounded `RecordBatch` chunks over `Db2RowStream` paired with Db2 cancel handle.
  - `vertebra-sybase`: `SybaseArrowStream` wrapping `SybaseArrowStreamExporter` chunked `RecordBatch` output paired with Sybase cancel.
  - `vertebra-bigquery`: `BigQueryArrowStream` wrapping bounded Arrow IPC batch channel / decoded Storage Read batches (seam extended by `ch10` `read_table_stream`).
  - `vertebra-databricks`: `DatabricksArrowStream` streaming decompressed `LZ4_FRAME`/IPC Arrow batches from REST external links or inline chunks paired with Databricks statement cancellation.
  - `vertebra-spanner`: `SpannerArrowStream` streaming chunked `RecordBatch`es from Spanner rows.
  - `vertebra-mongodb`: `MongoArrowStream` (enabling `arrow-ffi` on `vertebra-db` in `crates/vertebra-mongodb/Cargo.toml`) streaming bounded `RecordBatch` chunks from BSON documents.
- **Error Mapping**: Driver-specific cancellation errors map to `TransportError::Cancelled`, I/O errors to `TransportError::Io` / `TransportError::Closed`, and schema/codec failures to `TransportError::InvalidConfig` or `TransportError::Io(io::Error::other(...))` without panicking.
- **Zero-Row Preservation**: All 12 streams return the declared `SchemaRef` from `schema()` even when `poll_next_batch` yields zero rows (`Poll::Ready(None)`).

## Test Matrix

| Driver Group | Scope | Pass Condition |
| --- | --- | --- |
| Embedded (`duckdb`, `sqlite`) | Live in-memory query -> `ArrowStreamSource` | Multi-batch streaming, schema parity, zero-row query, and `CancelHandle` interrupt test |
| Network SQL (`postgres`, `oracle`, `mssql`, `mysql`, `db2`, `sybase`) | Pure-Rust unit tests over decoded rows / channels | Multi-batch `next_batch()`, empty-result `schema()`, error mapping, and `CancelHandle` signal |
| Cloud & Doc (`bigquery`, `databricks`, `spanner`, `mongodb`) | Pure-Rust unit tests over IPC / LZ4 / BSON chunks | Multi-batch decoding, empty stream, invalid payload `Err(TransportError)`, and cancel signal |
| Pure-Rust compilation | All 12 crates with `--no-default-features --lib` | Zero `pyo3` imports; zero Clippy warnings |

## Verification

```bash
for c in postgres oracle mssql mysql duckdb sqlite db2 sybase bigquery databricks spanner mongodb; do cargo check -p "vertebra-$c" --no-default-features --lib || exit 1; done && cargo test -p vertebra-duckdb -p vertebra-sqlite -p vertebra-bigquery -p vertebra-databricks -p vertebra-mongodb arrow_stream --quiet
```

## Acceptance Criteria

- All 12 Arrow-capable Rust driver crates expose a public pure-Rust type implementing `vertebra_db::ArrowStreamSource`.
- Every crate compiles cleanly under `cargo check -p <crate> --no-default-features --lib`.
- Unit tests in all 12 crates verify `schema()`, multi-batch streaming, zero-row behavior, and `CancelHandle` semantics.

[^pg-arrow-stream]: `crates/vertebra-postgres/src/portal/arrow_stream.rs::ArrowPortalStream` — PostgreSQL bounded Arrow portal stream.
[^ora-arrow]: `crates/vertebra-oracle/src/arrow.rs` — Oracle Arrow `RecordBatch` builder and SHM exporter.
[^mssql-arrow]: `crates/vertebra-mssql/src/arrow_export.rs::rows_to_record_batch` — MSSQL TDS-to-Arrow batch exporter.
[^mysql-arrow]: `crates/vertebra-mysql/src/arrow_ipc.rs` — MySQL Arrow IPC batch serializer.
[^duckdb-exec]: `crates/vertebra-duckdb/src/exec.rs` — DuckDB `RecordBatch` execution and rechunking.
[^sqlite-arrow]: `crates/vertebra-sqlite/src/arrow_bridge.rs` — SQLite Arrow batch bridge.
[^db2-arrow]: `crates/vertebra-db2/src/arrow_export.rs` — Db2 streaming Arrow `RecordBatch` exporter.
[^sybase-arrow]: `crates/vertebra-sybase/src/arrow_export.rs::SybaseArrowStreamExporter` — Sybase streaming Arrow exporter.
[^bq-arrow]: `crates/vertebra-bigquery/src/arrow_ipc.rs` — BigQuery Arrow IPC stream planner.
[^dbx-arrow]: `crates/vertebra-databricks/src/arrow_ipc.rs` — Databricks `LZ4_FRAME` and Arrow IPC stream bridge.
[^spanner-arrow]: `crates/vertebra-spanner/src/arrow_ipc.rs` — Spanner Arrow IPC exporter.
[^mongo-cargo]: `crates/vertebra-mongodb/Cargo.toml` — MongoDB crate manifest enabling `vertebra-db/arrow-ffi`.
