---
type: Spec
flow_id: vdp-stacked-prs
parent_flow: vdp-stacked-prs
chapter_id: ch02-arrow-stream-and-c-abi
title: "Chapter 2: ArrowStreamSource, Arrow C ABI & OLAP Broker Parity (#733, #736)"
description: "Define pure-Rust ArrowStreamSource and Arrow C Data Interface boundaries in vertebra-db, implement ArrowStreamSource across all 12 Arrow-capable Rust drivers, and add streaming BrokerEngineCapsule parity for BigQuery, Databricks, and DuckDB."
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters:
  - ch01-optional-pyo3-and-upgrades
replan_trigger: null
plan_revision: 2
plan_commit: "9e85026a8"
current_task: null
last_verified_checkpoint: "4ad1d2188"
last_reviewed_commit: 4ad1d2188
generated:
  by: "flow/0.30.1"
  at: "2027-01-01T22:30:00Z"
verified:
  - by: "agent:code-reviewer"
    at: "2027-01-02T02:27:00Z"
    commit: "4ad1d2188"
  - by: "agent:spec-reviewer"
    at: "2027-01-01T23:21:01Z"
    commit: "9e85026a8"
sources:
  - id: db-cargo
    resource: repo:crates/vertebra-db/Cargo.toml
    title: "vertebra-db Cargo features (arrow-ffi, arrow-shm, broker, transport)"
  - id: db-lib
    resource: repo:crates/vertebra-db/src/lib.rs
    title: "vertebra-db public exports and feature gates"
  - id: db-connection
    resource: repo:crates/vertebra-db/src/connection.rs::CancelHandle
    title: "Shared CancelHandle, BoxFuture, and TransportError contract"
  - id: db-arrow-ffi
    resource: repo:crates/vertebra-db/src/arrow_ffi.rs::ArrowFfiInput
    title: "Existing Arrow FFI input and IPC stream validator"
  - id: db-broker-state
    resource: repo:crates/vertebra-db/src/broker_state.rs::BrokerDialect
    title: "GenericBrokerEngine, BrokerDialect, and split_ipc_into_pages"
  - id: core-broker
    resource: repo:crates/vertebra-core/src/broker/mod.rs::DIALECT_TAG_BIGQUERY
    title: "Centralized broker dialect tag constants"
  - id: duckdb-broker
    resource: repo:crates/vertebra-duckdb/src/broker.rs
    title: "DuckDB BrokerDialect with paged select_arrow_ipc"
  - id: bq-client
    resource: repo:crates/vertebra-bigquery/src/client.rs::BigQueryClient
    title: "BigQuery REST v2 and Storage Read/Write client"
  - id: dbx-client
    resource: repo:crates/vertebra-databricks/src/client.rs::DatabricksClientConfig
    title: "Databricks REST v2.0 and Thrift SQL client"
  - id: py-broker-engines
    resource: repo:python/vertebra/extensions/broker/engines.py::BrokerEngineDiscovery
    title: "BrokerEngineDiscovery ENGINE_MODULES registry"
  - id: py-broker-transport
    resource: repo:python/vertebra/extensions/broker/transport.py::BaseBrokerTransport
    title: "BaseBrokerTransport dialect tag map and supported tag allowlist"
  - id: okf-drivers
    resource: repo:.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
    title: "OKF guide for database drivers and Arrow SHM bridges"
  - id: okf-broker
    resource: repo:.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md
    title: "OKF concept chapter for SHM broker and engine capsules"
tags:
  - arrow
  - c-data-interface
  - streaming
  - broker
  - drivers
  - pure-rust
---

# Chapter 2: `ArrowStreamSource`, Arrow C ABI & OLAP Broker Parity (`#733`, `#736`)

<!-- truth: start -->
- Lifts `BoxFuture`, `CancelHandle`, and `TransportError` out of `#[cfg(feature = "transport")]` in `vertebra-db` (keeping identical re-exports under `vertebra_db::connection`), enabling `vertebra-db --no-default-features --features arrow-ffi` with zero TLS or `pyo3` dependencies.
- Defines pure-Rust `ArrowStreamSource` (paired with `CancelHandle`) and `ArrowStreamBlockingReader` (`RecordBatchReader` over `vertebra_db::runtime::block_on_runtime`) in `crates/vertebra-db/src/arrow_stream.rs`, plus `DIALECT_TAG_DATABRICKS = 13` and `DIALECT_TAG_MONGODB = 14` in `crates/vertebra-core/src/broker/mod.rs`.
- Adds pure-Rust Arrow C Data Interface (`FFI_ArrowArray`, `FFI_ArrowSchema`, `FFI_ArrowArrayStream`), `ArrowStreamSource` <-> `FFI_ArrowArrayStream` export/import, and raw Arrow IPC `Bytes` boundaries in `crates/vertebra-db/src/arrow_c_abi.rs` without `pyo3`.
- Implements pure-Rust `ArrowStreamSource` across all 12 Arrow-capable Rust driver crates (`postgres`, `oracle`, `mssql`, `mysql`, `duckdb`, `sqlite`, `db2`, `sybase`, `bigquery`, `databricks`, `spanner`, `mongodb`).
- Adds `BrokerDialect` / `GenericBrokerEngine` / `broker_engine_capsule()` parity for `vertebra-bigquery` (`DIALECT_TAG_BIGQUERY = 7`) and `vertebra-databricks` (`DIALECT_TAG_DATABRICKS = 13`), implements paged `select_arrow_ipc` on `DuckDBBrokerDialect` (`6`), registers `bigquery` and `databricks` in `BrokerEngineDiscovery.ENGINE_MODULES` plus `BaseBrokerTransport`, and updates OKF docs.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Chapter Goal & Upstream Baseline

Downstream data-plane chapters (`ch03` streaming `ArrowWireTranscoder`, `ch04` `ArrowSlabRing`, `ch07`/`ch08` `vertebra-wire` `pgwire`/Flight, `ch10` BigQuery streaming, `ch12` Snowflake, `ch13` `vertebra-lake`, and `ch16` DataFusion pushdown) require one uniform pure-Rust Arrow batch stream trait and one `pyo3`-free Arrow C Data Interface / IPC boundary. This chapter resolves root roadmap requirements `R03` (`#733`) and `R04` (`#736`) from [`spec.md`](../../spec.md) on top of `ch01-optional-pyo3-and-upgrades`.

`ch02:t01` defines `ArrowStreamSource`, `ArrowStreamBlockingReader`, and the missing broker dialect tags (`13`, `14`). `ch02:t02` adds the pure-Rust Arrow C Data Interface and raw IPC `Bytes` bridge in `crates/vertebra-db/src/arrow_c_abi.rs`. `ch02:t03` implements `ArrowStreamSource` across all 12 Arrow-capable driver crates. `ch02:t04` adds streaming `BrokerDialect` / `GenericBrokerEngine` / `broker_engine_capsule()` parity for BigQuery, Databricks, and DuckDB (`select_arrow_ipc` paging), updates Python broker discovery and tag allowlists, and syncs OKF docs.

### 1.2 Scoped Source Surface

- **Core Broker & Shared DB**: [`crates/vertebra-core/src/broker/mod.rs`](../../../../../../crates/vertebra-core/src/broker/mod.rs)[^core-broker], [`crates/vertebra-db/Cargo.toml`](../../../../../../crates/vertebra-db/Cargo.toml)[^db-cargo], [`crates/vertebra-db/src/lib.rs`](../../../../../../crates/vertebra-db/src/lib.rs)[^db-lib], [`crates/vertebra-db/src/connection.rs`](../../../../../../crates/vertebra-db/src/connection.rs)[^db-connection], [`crates/vertebra-db/src/arrow_ffi.rs`](../../../../../../crates/vertebra-db/src/arrow_ffi.rs)[^db-arrow-ffi], [`crates/vertebra-db/src/broker_state.rs`](../../../../../../crates/vertebra-db/src/broker_state.rs)[^db-broker-state].
- **12 Arrow-Capable Driver Crates**: `postgres`, `oracle`, `mssql`, `mysql`, `duckdb`, `sqlite`, `db2`, `sybase`, `bigquery`[^bq-client], `databricks`[^dbx-client], `spanner`, `mongodb` (including [`crates/vertebra-duckdb/src/broker.rs`](../../../../../../crates/vertebra-duckdb/src/broker.rs)[^duckdb-broker]).
- **Python Broker & Stubs**: [`python/vertebra/extensions/broker/engines.py`](../../../../../../python/vertebra/extensions/broker/engines.py)[^py-broker-engines], [`python/vertebra/extensions/broker/transport.py`](../../../../../../python/vertebra/extensions/broker/transport.py)[^py-broker-transport], and `_native.pyi` stubs for `bigquery`, `databricks`, and `duckdb`.
- **OKF Knowledge**: [`database-drivers-and-dialers.md`](../../../../knowledge/domains/data/database-drivers-and-dialers.md)[^okf-drivers] and [`broker-and-shm-leases.md`](../../../../knowledge/domains/data/broker-and-shm-leases.md)[^okf-broker].

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Functional Requirements

- **CH02-R01 (`R03`)**: Define `ArrowStreamSource` (paired with `CancelHandle`) and `ArrowStreamBlockingReader` in `crates/vertebra-db/src/arrow_stream.rs`, decoupled from `feature = "transport"` and `feature = "pyo3"`, and add `DIALECT_TAG_DATABRICKS = 13` and `DIALECT_TAG_MONGODB = 14` to `crates/vertebra-core/src/broker/mod.rs`.
- **CH02-R02 (`R04`)**: Implement pure-Rust Arrow C Data Interface (`FFI_ArrowArray`, `FFI_ArrowSchema`, `FFI_ArrowArrayStream`), `ArrowStreamSource` <-> `FFI_ArrowArrayStream` export/import, and raw Arrow IPC `Bytes` encode/decode boundaries in `crates/vertebra-db/src/arrow_c_abi.rs`, verified under `--no-default-features --features arrow-ffi` with leak/drop/nested-type tests.
- **CH02-R03 (`R03`)**: Implement pure-Rust `ArrowStreamSource` across all 12 Arrow-capable Rust driver crates (`postgres`, `oracle`, `mssql`, `mysql`, `duckdb`, `sqlite`, `db2`, `sybase`, `bigquery`, `databricks`, `spanner`, `mongodb`).
- **CH02-R04 (`R03`)**: Implement `BrokerDialect` / `GenericBrokerEngine` / `broker_engine_capsule()` for `vertebra-bigquery` (`7`) and `vertebra-databricks` (`13`), implement paged `select_arrow_ipc` on `DuckDBBrokerDialect` (`6`), register `bigquery` and `databricks` in `BrokerEngineDiscovery.ENGINE_MODULES` and `BaseBrokerTransport`, and update OKF docs.

### 2.2 Concrete Module & Signature Contracts

#### Shared Cancel & Error Seam (`crates/vertebra-db/src/cancel.rs`)
- Move `BoxFuture`, `CancelHandle`, and `TransportError` from `crates/vertebra-db/src/connection.rs` into an always-compiled module `crates/vertebra-db/src/cancel.rs` (using `thiserror` unconditionally or standard `Display`/`Error` impls so `vertebra-db --no-default-features` adds zero TLS/networking crates).
- Re-export `BoxFuture`, `CancelHandle`, and `TransportError` from both `crates/vertebra-db/src/connection.rs` (zero breakage for `transport` callers) and `crates/vertebra-db/src/lib.rs`.
- Update `crates/vertebra-db/Cargo.toml`: set optional `tokio = { workspace = true, optional = true, features = ["sync"] }` and update `arrow-ffi = ["runtime", "dep:arrow-array", "dep:arrow-buffer", "dep:arrow-data", "dep:arrow-ipc", "dep:arrow-schema", "dep:bytes", "dep:tokio"]` so `ChannelArrowStreamSource` compiles under `--no-default-features --features arrow-ffi --lib` with zero `pyo3` or `transport`, while `dialer`, `transport`, and `pyo3` enable `"tokio/net"`, `"tokio/time"`, `"tokio/io-util"`, and `"tokio/rt-multi-thread"` as needed.

#### Pure-Rust `ArrowStreamSource` Contract (`crates/vertebra-db/src/arrow_stream.rs`)
```rust
pub trait ArrowStreamSource: Send + Unpin {
    fn schema(&self) -> SchemaRef;
    fn poll_next_batch(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>>;
    fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
        None
    }
}
```
- Provide `ArrowStreamSourceExt::next_batch(&mut self)` (returning a zero-allocation `NextBatchFuture`), `VecArrowStreamSource`, `ChannelArrowStreamSource` (bounded `tokio::sync::mpsc::Receiver<Result<RecordBatch, TransportError>>` + optional `Arc<dyn CancelHandle>`), and `ArrowStreamBlockingReader` implementing `Iterator<Item = Result<RecordBatch, ArrowError>>` + `RecordBatchReader` via `crate::runtime::block_on_runtime`.

#### Pure-Rust Arrow C Data Interface & IPC `Bytes` Contract (`crates/vertebra-db/src/arrow_c_abi.rs`)
- `pub fn export_record_batch_ffi(batch: &RecordBatch) -> Result<(FFI_ArrowArray, FFI_ArrowSchema), TransportError>` (preserving top-level schema metadata on `FFI_ArrowSchema`).
- `pub unsafe fn import_record_batch_ffi(array: FFI_ArrowArray, schema: &FFI_ArrowSchema) -> Result<RecordBatch, TransportError>` (validating released pointers, non-Struct schemas, and top-level null counts; preserving schema metadata and zero-column row counts).
- `pub fn export_stream_ffi(source: Box<dyn ArrowStreamSource>) -> FFI_ArrowArrayStream` (wrapping `ArrowStreamBlockingReader` so C-side `release` drops the producer cleanly).
- `pub fn import_stream_ffi(stream: FFI_ArrowArrayStream) -> Result<Box<dyn ArrowStreamSource>, TransportError>` (wrapping `RecordBatchStreamReader::try_new(stream)`).
- Raw IPC `Bytes` boundaries: `encode_batches_to_ipc_bytes(&Schema, &[RecordBatch]) -> Result<Bytes, TransportError>`, `collect_stream_to_ipc_bytes(&mut dyn ArrowStreamSource) -> impl Future<Output = Result<Bytes, TransportError>>`, and `decode_ipc_bytes_to_stream(Bytes) -> Result<Box<dyn ArrowStreamSource>, TransportError>`.

#### Broker Dialect Tags & OLAP Broker Parity
- `crates/vertebra-core/src/broker/mod.rs`: `pub const DIALECT_TAG_DATABRICKS: u16 = 13;` and `pub const DIALECT_TAG_MONGODB: u16 = 14;`.
- `crates/vertebra-duckdb/src/broker.rs`: override `BrokerDialect::select_arrow_ipc` so `req.chunk_rows > 0` returns paged `BrokerArrowResult` (`columns` + `chunk_rows`-bounded `BrokerArrowPage` entries) instead of one monolithic `ArrowShm` segment with empty column names.
- `crates/vertebra-bigquery/src/broker.rs` (`DIALECT_TAG_BIGQUERY = 7`) and `crates/vertebra-databricks/src/broker.rs` (`DIALECT_TAG_DATABRICKS = 13`): implement `BrokerDialect`, `GenericBrokerEngine`, `select_arrow_ipc`, and `#[cfg(feature = "pyo3")] pub fn broker_engine_capsule`.
- `python/vertebra/extensions/broker/engines.py`: append `"vertebra.db.adapters.bigquery._native"` and `"vertebra.db.adapters.databricks._native"` to `BrokerEngineDiscovery.ENGINE_MODULES` (10 engines total).
- `python/vertebra/extensions/broker/transport.py`: add `"databricks": 13` and `"mongodb": 14` to `BaseBrokerTransport._DIALECT_TAGS` and add `7` and `13` to `BaseBrokerTransport._SUPPORTED_BROKER_DIALECT_TAGS`.

### Non-Goals / Out-of-Scope

- Changing `ArrowWireTranscoder` or `VRE2` streaming (`ch03`), `ArrowSlabRing` (`ch04`), or adding BigQuery Storage Read backpressure / LZ4+ZSTD IPC (`ch10`).
- Adding `BrokerEngineCapsule` for MongoDB, Spanner, Redis, or Valkey (`DIALECT_TAG_MONGODB = 14` is reserved in `vertebra-core` and `_DIALECT_TAGS` only).
- Adding Python PyCapsule export wrappers on `ArrowCursor` beyond existing `arrow_ffi.rs` (covered by `ch03`/`ch16`).

### Failure Modes & Invariants

- **Zero C ABI memory leaks or double-frees**: Dropping an `FFI_ArrowArrayStream` after partial consumption must invoke `release`, drop the boxed `ArrowStreamSource`, and free all buffers without leaking or double-releasing; already-released FFI structs must fail cleanly with `TransportError`.
- **No deadlock inside active Tokio runtimes**: `ArrowStreamBlockingReader` and `export_stream_ffi` drive async `ArrowStreamSource` polling via `vertebra_db::runtime::block_on_runtime`, which runs on a scoped helper thread when `Handle::try_current().is_ok()`.
- **Pure-Rust driver parity**: Every one of the 12 driver `ArrowStreamSource` implementations must compile under `--no-default-features` with zero `pyo3` dependencies.
- **Stubtest parity**: Every new `broker_engine_capsule` PyO3 export (`bigquery`, `databricks`) must be declared in both `__all__` and `_native.pyi` so `mypy.stubtest` stays green.

## 3. Documentation & OKF Knowledge Plan

Status: [2/2 files documented]

| Target File | Kind | Owning Task | Update Summary |
| --- | --- | --- | --- |
| `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` | OKF | `ch02:t04` | Document pure-Rust `ArrowStreamSource`, `ArrowStreamBlockingReader`, and `arrow_c_abi` C Data Interface / raw IPC `Bytes` boundaries across all 12 Arrow-capable drivers. |
| `.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md` | OKF | `ch02:t04` | Update `BrokerEngineCapsule` count from 8 to 10 (adding BigQuery `7` and Databricks `13`), document DuckDB `select_arrow_ipc` paging, and record `DIALECT_TAG_DATABRICKS = 13` / `DIALECT_TAG_MONGODB = 14`. |

## 4. Requirement-to-Task Traceability Matrix

| Req ID | Roadmap Ref | Task ID | Verification Seam |
| --- | --- | --- | --- |
| `CH02-R01` | `R03` (`#733`) | `ch02:t01` | `vertebra-db --no-default-features --features arrow-ffi` unit tests + `vertebra-core` dialect tag tests |
| `CH02-R02` | `R04` (`#736`) | `ch02:t02` | `arrow_c_abi` cross-ABI round-trip, nested types, metadata, early-drop leak, and malformed FFI tests |
| `CH02-R03` | `R03` (`#733`) | `ch02:t03` | Pure-Rust `--no-default-features` unit tests for `ArrowStreamSource` across all 12 Arrow-capable drivers |
| `CH02-R04` | `R03` (`#733`) | `ch02:t04` | Rust broker unit tests (`duckdb`, `bigquery`, `databricks`) + Python broker discovery/transport tests + OKF validation |

## 5. Implementation Plan

- [x] [ae0108a] `ch02:t01` — Define pure-Rust `ArrowStreamSource`, `ArrowStreamBlockingReader`, and `DIALECT_TAG_DATABRICKS`/`MONGODB` (`tasks/t01-arrow-stream-source-and-dialect-tags.md`)
- [x] [05742f0] `ch02:t02` — Implement pure-Rust Arrow C Data Interface & raw IPC `Bytes` boundaries in `arrow_c_abi.rs` (`tasks/t02-pure-rust-arrow-c-abi-and-ipc.md`)
- [x] [bf14b94] `ch02:t03` — Implement pure-Rust `ArrowStreamSource` across all 12 Arrow-capable Rust driver crates (`tasks/t03-driver-arrow-stream-source-impls.md`)
- [x] [5ce076f] `ch02:t04` — Add streaming broker capsules for BigQuery, Databricks, and DuckDB paging, wire Python discovery, and sync OKF docs (`tasks/t04-olap-broker-capsules-and-docs.md`)

### Fast Chapter Gate (`< 60s`)

Run one focused check across `vertebra-core`, `vertebra-db` (`--no-default-features --features arrow-ffi`), OLAP broker crates, Python broker tests, and OKF/review validation:

```bash
cargo fmt --all -- --check && cargo check -p vertebra-db --no-default-features --features arrow-ffi --lib && cargo test -p vertebra-db --no-default-features --features arrow-ffi --quiet && cargo test -p vertebra-core --test it broker --quiet && cargo test -p vertebra-duckdb -p vertebra-bigquery -p vertebra-databricks broker --quiet && uv run --no-sync pytest tests/unit/extensions/broker/test_shm_broker.py tests/unit/extensions/broker/test_transport.py -q --tb=short && flow okf validate --strict --json && make review-check
```

Reserve full workspace lint/stubtest, companion wheel isolation checks, and live database conformance runs for PR closeout and CI per [`knowledge/workflow.md`](../../../../knowledge/workflow.md).

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`status: stable`, `plan_revision: 2`, `plan_commit: "9e85026a8"`, `last_verified_checkpoint: "4ad1d2188"`, `last_reviewed_commit: "4ad1d2188"`).
- **Progress**: `4/4` tasks completed (`ch02:t01` `ae0108a88`, `ch02:t02` `05742f0d7`, `ch02:t03` `bf14b94e5`, `ch02:t04` `5ce076f30`; review fixes at `5fed69281` and `4ad1d2188`) and unanimously approved by independent code conformance, quality/debloat, and runtime IPC/FFI reviewers.
- **Next Action**: Stack `ch05-http-lame-duck-h2-otlp` atop `feat/ch02-arrow-stream-and-c-abi`.

[^db-cargo]: `crates/vertebra-db/Cargo.toml` — `vertebra-db` Cargo features (`arrow-ffi`, `arrow-shm`, `broker`, `transport`).
[^db-lib]: `crates/vertebra-db/src/lib.rs` — `vertebra-db` public exports and feature gates.
[^db-connection]: `crates/vertebra-db/src/connection.rs::CancelHandle` — Shared `CancelHandle`, `BoxFuture`, and `TransportError` contract.
[^db-arrow-ffi]: `crates/vertebra-db/src/arrow_ffi.rs::ArrowFfiInput` — Existing Arrow FFI input and IPC stream validator.
[^db-broker-state]: `crates/vertebra-db/src/broker_state.rs::BrokerDialect` — `GenericBrokerEngine`, `BrokerDialect`, and `split_ipc_into_pages`.
[^core-broker]: `crates/vertebra-core/src/broker/mod.rs::DIALECT_TAG_BIGQUERY` — Centralized broker dialect tag constants.
[^duckdb-broker]: `crates/vertebra-duckdb/src/broker.rs` — DuckDB `BrokerDialect` with paged `select_arrow_ipc`.
[^bq-client]: `crates/vertebra-bigquery/src/client.rs::BigQueryClient` — BigQuery REST v2 and Storage Read/Write client.
[^dbx-client]: `crates/vertebra-databricks/src/client.rs::DatabricksClientConfig` — Databricks REST v2.0 and Thrift SQL client.
[^py-broker-engines]: `python/vertebra/extensions/broker/engines.py::BrokerEngineDiscovery` — `BrokerEngineDiscovery` `ENGINE_MODULES` registry.
[^py-broker-transport]: `python/vertebra/extensions/broker/transport.py::BaseBrokerTransport` — `BaseBrokerTransport` dialect tag map and supported tag allowlist.
[^okf-drivers]: `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` — OKF guide for database drivers and Arrow SHM bridges.
[^okf-broker]: `.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md` — OKF concept chapter for SHM broker and engine capsules.
