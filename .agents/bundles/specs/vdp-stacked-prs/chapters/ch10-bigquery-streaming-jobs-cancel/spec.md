---
type: Spec
flow_id: vdp-stacked-prs
parent_flow: vdp-stacked-prs
chapter_id: ch10-bigquery-streaming-jobs-cancel
title: "BigQuery Streaming Storage Read, LZ4/ZSTD IPC, Jobs & Cancel"
description: "Enable LZ4/ZSTD Arrow IPC validation, add backpressured ArrowStreamSource Storage Read with snapshot_time, offset resume, and gRPC ca_pem/TLS, plus submit_query_job_and_wait DestinationTableRef and cancel_job."
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters:
  - ch02-arrow-stream-and-c-abi
replan_trigger: null
plan_revision: 2
plan_commit: "9e85026a8"
current_task: null
last_verified_checkpoint: "182b1beef"
last_reviewed_commit: 182b1beef
generated:
  by: "flow/0.30.1"
  at: "2027-01-01T22:30:00Z"
verified:
  - by: "agent:code-reviewer"
    at: "2027-01-02T04:00:00Z"
    commit: "182b1beef"
  - by: "agent:spec-reviewer"
    at: "2027-01-01T23:21:01Z"
    commit: "9e85026a8"
sources:
  - id: root-spec
    resource: repo:.agents/bundles/specs/vdp-stacked-prs/spec.md
    title: "Master stacked-PR roadmap, ArrowStreamSource contract, and Upstream Blocker Policy"
  - id: db-cargo
    resource: repo:crates/vertebra-db/Cargo.toml
    title: "vertebra-db arrow-ffi feature and arrow-ipc dependency"
  - id: db-arrow-ffi
    resource: repo:crates/vertebra-db/src/arrow_ffi.rs::validate_ipc_record_batch
    title: "Arrow IPC record-batch header validation and guarded stream decoding"
  - id: db-connection
    resource: repo:crates/vertebra-db/src/connection.rs::CancelHandle
    title: "Shared CancelHandle and TransportError primitives (lifted to crates/vertebra-db/src/cancel.rs in ch02)"
  - id: bq-cargo
    resource: repo:crates/vertebra-bigquery/Cargo.toml
    title: "vertebra-bigquery crate features and dependencies"
  - id: bq-client
    resource: repo:crates/vertebra-bigquery/src/client.rs::BigQueryClient
    title: "BigQuery REST v2 and Storage Read/Write API v1 client"
  - id: bq-codec
    resource: repo:crates/vertebra-bigquery/src/codec.rs::BigQueryQueryOptions
    title: "BigQuery REST v2 payload encoding, response decoding, and options"
  - id: bq-arrow-ipc
    resource: repo:crates/vertebra-bigquery/src/arrow_ipc.rs::ArrowAppendPlan
    title: "BigQuery Storage Read SHM writer and Arrow append planner"
  - id: bq-lib
    resource: repo:crates/vertebra-bigquery/src/lib.rs::SyncBigQueryClient
    title: "PyO3 sync and async BigQuery client bindings"
  - id: bq-py-driver
    resource: repo:python/vertebra/db/adapters/bigquery/driver.py::SyncBigQueryDriver
    title: "Python sync and async BigQuery drivers and protocols"
tags:
  - bigquery
  - arrow-ipc
  - streaming
  - grpc-tls
  - gcp
  - drivers
---

# BigQuery Streaming Storage Read, LZ4/ZSTD IPC, Jobs & Cancel

<!-- truth: start -->
- Resolves GitHub `#721` (P0) across `vertebra-db`, `vertebra-bigquery`, and `python/vertebra/db/adapters/bigquery/`, stacked on `ch02-arrow-stream-and-c-abi` (`ArrowStreamSource` + optional `pyo3` + upgraded GCP/Arrow crates from `ch01`).
- `ch10:t01` enables `arrow-ipc` `lz4` and `zstd` features on `vertebra-db` / `vertebra-bigquery` and updates `validate_ipc_record_batch` to validate and accept supported `BodyCompression` codecs (`LZ4_FRAME`, `ZSTD`).
- `ch10:t02` adds backpressured `BigQueryClient::read_table_stream` implementing `ArrowStreamSource` over a bounded `tokio::sync::mpsc` channel using per-frame IPC decoding (`read_ipc_meta_header` / `arrow_ipc::root_as_message` -> `validate_ipc_record_batch` -> `arrow_ipc::reader::read_record_batch` or persistent `StreamDecoder`), wires `TableModifiers.snapshot_time`, exposes bounded `offset` resume on transient gRPC failures, and wires gRPC `ca_pem` via `with_extension(ClientTlsConfig)` plus `tls_profile="strict"` if supported by upgraded `google-cloud-gax` (failing closed with `Err(BigQueryError::InvalidArgument(...))` and an Upstream Blocker Review Note in `database-driver-limitations.md` for either `ca_pem` or `tls_profile="strict"` if upstream lacks the required hook).
- `ch10:t03` adds `DestinationTableRef`, `submit_query_job_and_wait(...) -> DestinationTableRef` (polling `jobs.get` without REST JSON row draining), `cancel_job(project_id, location, job_id)`, and explicit `snapshot_time_unix_micros: int | None = None` on `Sync/AsyncBigQueryClientProtocol.read_table_arrow` and `Sync/AsyncBigQueryDriver.select_to_arrow` (with fail-closed or explicit `FOR SYSTEM_TIME AS OF TIMESTAMP_MICROS(...)` REST fallback) across pure Rust (`--no-default-features`), PyO3, Python drivers, and OKF docs.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

`vertebra-bigquery` currently buffers all `ReadRows` responses from parallel Storage Read streams in memory before writing one `VTBARROW` segment[^bq-client], defaults Storage Read to `LZ4_FRAME` compression while `vertebra-db::arrow_ffi::validate_ipc_record_batch` unconditionally rejects compressed `BodyCompression` headers[^db-arrow-ffi], ignores `ca_pem` on Storage Read/Write gRPC clients[^bq-client], lacks `TableModifiers.snapshot_time` and `offset` resume handling, and lacks non-draining query-job submission (`DestinationTableRef`) and job cancellation (`#721`).

This chapter completes `#721` in three ordered tasks so pure-Rust (`--no-default-features`) and Python callers can submit large BigQuery jobs, stream compressed Arrow batches with bounded memory and cancellation, read point-in-time snapshots, cancel running jobs, and trust custom gRPC CAs.

### 1.2 Upstream Honesty Policy & `ch02` Dependency

This chapter stacks on `ch02-arrow-stream-and-c-abi` (which builds on `ch01-optional-pyo3-and-upgrades`)[^root-spec].

- `ch01` upgrades `arrow-*`, `google-cloud-bigquery`, `google-cloud-gax`, and `tonic`, and makes `pyo3` optional (`default = ["pyo3"]`) on `crates/vertebra-bigquery`[^bq-cargo].
- `ch02` introduces `ArrowStreamSource` in `crates/vertebra-db/src/arrow_stream.rs` and lifts `CancelHandle` and `TransportError` into `crates/vertebra-db/src/cancel.rs` (preserving identical re-exports at `vertebra_db::connection`[^db-connection]).
- For custom gRPC `ca_pem` and `tls_profile="strict"` on Storage Read/Write gRPC channels: inspect upgraded `google-cloud-gax` / `tonic` during `ch10:t02`. Wire `with_extension(ClientTlsConfig)` for `ca_pem` and custom `rustls::ClientConfig` (`build_strict_tls_config(ca_pem)`) for `tls_profile="strict"` on `Read::builder()` and `Write::builder()` when supported upstream. If upgraded `google-cloud-gax` lacks a working `ClientTlsConfig` hook for `ca_pem` or lacks custom `rustls::ClientConfig` for `tls_profile="strict"`, fail closed in `storage_read()` and `storage_write()` with `Err(BigQueryError::InvalidArgument(...))` and record an explicit **Upstream Blocker Review Note** in task notes and [`.agents/bundles/knowledge/domains/data/database-driver-limitations.md`](../../../../knowledge/domains/data/database-driver-limitations.md).

### 1.3 Scoped Codebase Findings

| Surface | Existing Behavior (`path::Symbol`) | Gap Closed in `ch10` |
| --- | --- | --- |
| Arrow IPC compression | `crates/vertebra-db/Cargo.toml`[^db-cargo] omits `arrow-ipc/lz4` and `arrow-ipc/zstd`; `validate_ipc_record_batch`[^db-arrow-ffi] rejects every `batch.compression().is_some()`. | Enable `lz4`/`zstd` features and validate supported `BodyCompression` codecs (`ch10:t01`). |
| Storage Read streaming & TLS | `read_table_to_shm_arrow_with_compression`[^bq-client] and `arrow_ipc.rs`[^bq-arrow-ipc] drain all streams with hardcoded `set_offset(0)`, no `snapshot_time`, and no `ca_pem` on `Read::builder()`/`Write::builder()`. | Add bounded `mpsc` `read_table_stream` (`ArrowStreamSource`), `snapshot_time`, `offset` resume policy, and gRPC `ca_pem` / strict TLS check (`ch10:t02`). |
| Query jobs & cancellation | `execute_jobs_insert_query`[^bq-client] immediately calls `jobs.getQueryResults` and drains JSON rows; no `DestinationTableRef` or `jobs.cancel` method exists[^bq-codec][^bq-py-driver]. | Add `DestinationTableRef`, `submit_query_job_and_wait`, and `cancel_job` across Rust, PyO3, and Python (`ch10:t03`). |

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Functional Requirements (`R14`)

- **R14a (`ch10:t01`)**: Enable `arrow-ipc` `lz4` and `zstd` features on `vertebra-db` (`arrow-ffi`) and `vertebra-bigquery`, and update `validate_ipc_record_batch` to validate `BodyCompressionMethod::BUFFER` and supported codecs (`LZ4_FRAME`, `ZSTD`) while rejecting unknown methods/codecs and out-of-bounds buffer slices.
- **R14b (`ch10:t02`)**: Add backpressured `BigQueryClient::read_table_stream` implementing `ArrowStreamSource` over a bounded `tokio::sync::mpsc::channel` across parallel `ReadStream` workers with cooperative cancellation (`CancelHandle` from `crates/vertebra-db/src/cancel.rs`) and per-frame IPC decoding (`read_ipc_meta_header` / `arrow_ipc::root_as_message` -> `validate_ipc_record_batch` -> `arrow_ipc::reader::read_record_batch` or persistent `StreamDecoder`); wire `TableModifiers::new().set_snapshot_time(...)`; implement and expose Storage Read `offset` resume policy on transient gRPC `UNAVAILABLE` / stream splits; wire custom gRPC `ca_pem` via `with_extension(tonic::transport::ClientTlsConfig)` on `Read::builder()` and `Write::builder()`, plus `tls_profile="strict"` if upgraded `google-cloud-gax` supports custom `rustls::ClientConfig` (failing closed with `Err(BigQueryError::InvalidArgument(...))` + Upstream Blocker Review Note for either `ca_pem` or `tls_profile="strict"` if upstream lacks the required hook).
- **R14c (`ch10:t03`)**: Add `DestinationTableRef` parsed from `configuration.query.destinationTable`, `submit_query_job_and_wait(...) -> DestinationTableRef` (polling `jobs.get` without draining JSON rows), `cancel_job(project_id, location, job_id)` (`POST .../jobs/{jobId}/cancel`), and `snapshot_time_unix_micros: int | None = None` on `Sync/AsyncBigQueryClientProtocol.read_table_arrow` and `Sync/AsyncBigQueryDriver.select_to_arrow` (with fail-closed or explicit `FOR SYSTEM_TIME AS OF TIMESTAMP_MICROS(...)` REST fallback) in pure Rust (`--no-default-features`), PyO3 (`SyncBigQueryClient`, `AsyncBigQueryClient`), and Python (`SyncBigQueryDriver`, `AsyncBigQueryDriver`), plus unit tests in `tests/unit/db/adapters/bigquery/test_driver.py` and OKF doc updates.

### 2.2 Concrete Type & Method Contracts

#### Validated Arrow IPC `BodyCompression` (`crates/vertebra-db/src/arrow_ffi.rs`)
- `validate_ipc_record_batch(batch: &arrow_ipc::RecordBatch<'_>, body_len: usize) -> Result<(), String>`:
  - If `let Some(comp) = batch.compression()`: require `comp.method() == arrow_ipc::BodyCompressionMethod::BUFFER` and `matches!(comp.codec(), arrow_ipc::CompressionType::LZ4_FRAME | arrow_ipc::CompressionType::ZSTD)`; reject any other method or codec with a descriptive error.
  - Preserve existing non-negative `batch.length()`, `ipc_range_within_body(buffer.offset(), buffer.length(), body_len)`, and `node.null_count() <= node.length()` checks.
- Enable `arrow-ipc/lz4` and `arrow-ipc/zstd` under `vertebra-db`'s `arrow-ffi` feature (and `vertebra-bigquery`'s `arrow-ipc` dependency) so `StreamReader` / `FileReader` decompress both codecs everywhere `arrow-ffi` is active.

#### Streaming Storage Read & gRPC TLS (`crates/vertebra-bigquery/src/{client.rs,arrow_ipc.rs}`)
- `BigQueryReadResumePolicy { pub max_retries_per_stream: usize, pub initial_backoff: Duration, pub max_backoff: Duration }` with sensible defaults (`max_retries_per_stream: 3`, `initial_backoff: 100ms`, `max_backoff: 2s`).
- `BigQueryReadStreamOptions`: `selected_fields: Vec<String>`, `row_restriction: Option<String>`, `max_streams: i32`, `compression: BigQueryArrowCompression`, `snapshot_time_unix_micros: Option<i64>` (converted to `google_cloud_wkt::Timestamp`), `channel_capacity: usize` (default `8`, clamped `>= 1`), and `resume_policy: BigQueryReadResumePolicy`.
- `BigQueryReadStream`: owns `SchemaRef`, bounded `tokio::sync::mpsc::Receiver<Result<RecordBatch, TransportError>>`, `Arc<BigQueryReadCancelHandle>` (implements `CancelHandle` from `crates/vertebra-db/src/cancel.rs`), and background task abort guard; implements `ArrowStreamSource` (`schema`, `poll_next_batch`, `cancel_handle`).
- `BigQueryClient::read_table_stream(&self, project_id: &str, dataset_id: &str, table_id: &str, options: BigQueryReadStreamOptions) -> Result<BigQueryReadStream, BigQueryError>`: creates read session with `TableModifiers::new().set_snapshot_time(...)` when `snapshot_time_unix_micros` is set, decodes schema once via `arrow-ipc`, spawns one task per `ReadStream` decoding each compressed/uncompressed `ArrowRecordBatch` frame via `read_ipc_meta_header` / `arrow_ipc::root_as_message` -> `validate_ipc_record_batch` -> `arrow_ipc::reader::read_record_batch` (or a persistent `arrow_ipc::reader::StreamDecoder`) without re-instantiating `StreamReader::try_new` per batch, sends over bounded `mpsc::Sender` (applying real backpressure), and resumes with `.set_offset(cumulative_rows_read)` on retryable gRPC errors (`UNAVAILABLE`, `INTERNAL`, `RESOURCE_EXHAUSTED`).
- `storage_read()` / `storage_write()`: attach `tonic::transport::ClientTlsConfig::new().with_webpki_roots().ca_certificate(tonic::transport::Certificate::from_pem(pem))` via `.with_extension(...)` when `config.ca_pem` is `Some(...)` (failing closed with `Err(BigQueryError::InvalidArgument(...))` + Upstream Blocker Review Note if upgraded `google-cloud-gax` lacks a working `ClientTlsConfig` hook); apply custom `rustls::ClientConfig` under `TlsProfile::Strict` if supported upstream, else fail closed with `Err(BigQueryError::InvalidArgument(...))` + Upstream Blocker Review Note.

#### Non-Draining Query Jobs & Cancellation (`codec.rs`, `client.rs`, `lib.rs`, `driver.py`)
- `DestinationTableRef { pub project_id: String, pub dataset_id: String, pub table_id: String, pub job_id: Option<String>, pub location: Option<String> }` with `extract_destination_table_ref(resp: &Value) -> Result<DestinationTableRef, BigQueryError>` and `table_resource(&self) -> String`.
- `BigQueryCancelJobResult { pub project_id: String, pub job_id: String, pub location: Option<String>, pub state: String }`.
- `BigQueryClient::submit_query_job_and_wait(&self, sql: &str, params: &[BigQueryQueryParameter], options: &BigQueryQueryOptions) -> Result<DestinationTableRef, BigQueryError>` (`POST .../jobs` then poll `GET .../jobs/{jobId}?location=...` until `status.state == "DONE"`).
- `BigQueryClient::cancel_job(&self, project_id: &str, location: Option<&str>, job_id: &str) -> Result<BigQueryCancelJobResult, BigQueryError>` (`POST .../jobs/{jobId}/cancel` with optional `?location=...`).
- PyO3 (`SyncBigQueryClient`, `AsyncBigQueryClient`[^bq-lib]) and Python drivers (`SyncBigQueryDriver`, `AsyncBigQueryDriver`[^bq-py-driver]): expose `submit_query_job_and_wait(...)`, `cancel_job(...)`, and explicit `snapshot_time_unix_micros: int | None = None` on `SyncBigQueryClientProtocol.read_table_arrow`, `AsyncBigQueryClientProtocol.read_table_arrow`, `SyncBigQueryDriver.select_to_arrow`, and `AsyncBigQueryDriver.select_to_arrow`. On REST fallback when `snapshot_time_unix_micros` is set, fail closed (or emit explicit `FOR SYSTEM_TIME AS OF TIMESTAMP_MICROS(...)` for validated table references) rather than silently reading latest data.

### 2.3 Non-Goals / Out-of-Scope

- No changes to `crates/vertebra-db/src/arrow_shm.rs::parse_ipc_stream_frames` raw uncompressed pass-through guard required by BigQuery Storage Write `AppendRows` and Databricks.
- No DataFusion `TableProvider` integration in this chapter (`ch16` consumes `read_table_stream` and `submit_query_job_and_wait`).
- No edits to `crates/vertebra-spanner` or `crates/vertebra-oracle`.

### 2.4 Failure Modes / Invariants

- **Bounded memory on large table reads**: `read_table_stream` never buffers all batches before yielding; `mpsc::Sender::send().await` halts upstream `ReadRows` decoding when `channel_capacity` batches are queued.
- **Immediate cleanup on drop or cancel**: Dropping `BigQueryReadStream` or invoking `cancel_handle.cancel()` aborts all spawned `ReadRows` tasks so gRPC streams close promptly without leaking tasks.
- **Zero duplicate rows on resume**: Per-stream `cumulative_rows_read` advances only after a batch is received from `ReadRows`, and reconnect passes `set_offset(cumulative_rows_read)`.
- **Zero REST JSON row draining**: `submit_query_job_and_wait` hits only `jobs.insert` and `jobs.get` (`status.state == "DONE"`), never `jobs.getQueryResults`.
- **Fail-closed gRPC TLS**: Invalid `ca_pem` fails in `BigQueryClient::new`; if upgraded `google-cloud-gax` lacks a working `ClientTlsConfig` hook for `ca_pem` or lacks custom `rustls::ClientConfig` for `tls_profile="strict"`, `storage_read()`/`storage_write()` fail closed with `Err(BigQueryError::InvalidArgument(...))` plus an Upstream Blocker Review Note rather than silently downgrading.

## 3. Documentation & OKF Knowledge Plan

Status: [3/3 files documented]

| Target File | Kind | Task | Summary of Update |
| --- | --- | --- | --- |
| [`.agents/bundles/knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md`](../../../../knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md) | OKF | `ch10:t03` | Document LZ4/ZSTD IPC validation, `read_table_stream` (`ArrowStreamSource`), `snapshot_time`, `offset` resume, gRPC `ca_pem`, `submit_query_job_and_wait`, and `cancel_job`. |
| [`.agents/bundles/knowledge/domains/data/database-driver-limitations.md`](../../../../knowledge/domains/data/database-driver-limitations.md) | OKF | `ch10:t02`, `ch10:t03` | Update BigQuery gRPC TLS status and record any Upstream Blocker Review Note if `tls_profile="strict"` remains unsupported on gRPC. |
| `crates/vertebra-bigquery/README.md` | Crate Docs | `ch10:t02` | Update the TLS summary so `ca_pem` reflects Storage Read/Write gRPC support accurately. |

## 4. Requirement-to-Task Traceability Matrix

| Req ID | Issue | Task ID | Verification Strategy |
| --- | --- | --- | --- |
| `R14a` | `#721` | `ch10:t01` | Rust unit tests in `crates/vertebra-db/src/arrow_ffi.rs` round-tripping LZ4_FRAME and ZSTD IPC streams/files and rejecting unknown compression headers. |
| `R14b` | `#721` | `ch10:t02` | Rust unit/stub tests in `crates/vertebra-bigquery` for bounded backpressure, cancellation, `snapshot_time`, `offset` resume on `UNAVAILABLE`, gRPC `ca_pem` TLS, and fail-closed `strict` TLS check. |
| `R14c` | `#721` | `ch10:t03` | Pure-Rust `--no-default-features` check + mock HTTP wire tests (`bigquery_wire_tests.rs`) for `submit_query_job_and_wait` and `cancel_job` + Python unit tests (`test_driver.py`) + OKF strict validation. |

## 5. Implementation Plan

- [x] [182b1be] `ch10:t01` — Enable `arrow-ipc` `lz4`/`zstd` features and accept validated `BodyCompression` in `validate_ipc_record_batch` ([`tasks/t01-arrow-ipc-lz4-zstd-validation.md`](tasks/t01-arrow-ipc-lz4-zstd-validation.md))
- [x] [182b1be] `ch10:t02` — Add backpressured `read_table_stream` (`ArrowStreamSource`), `snapshot_time`, `offset` resume, and gRPC `ca_pem`/TLS ([`tasks/t02-bigquery-streaming-read-and-grpc-tls.md`](tasks/t02-bigquery-streaming-read-and-grpc-tls.md))
- [x] [182b1be] `ch10:t03` — Add `DestinationTableRef`, `submit_query_job_and_wait`, and `cancel_job` across Rust, PyO3, Python, and OKF docs ([`tasks/t03-bigquery-destination-table-and-cancel.md`](tasks/t03-bigquery-destination-table-and-cancel.md))

### Fast Chapter Check (`< 60s`)

```bash
cargo fmt --all -- --check && cargo test -p vertebra-db --features arrow-ffi --lib arrow_ffi && cargo check -p vertebra-bigquery --no-default-features && cargo test -p vertebra-bigquery && cargo clippy -p vertebra-db -p vertebra-bigquery --all-targets -- -D warnings && uv run --no-sync pytest tests/unit/db/adapters/bigquery/ -q --tb=short && uv run --no-sync ruff check python/vertebra/db/adapters/bigquery/ tests/unit/db/adapters/bigquery/ && make review-check
```

Reserve live GCP/emulator BigQuery conformance (`make db-conformance ENGINE=bigquery`) and companion wheel checks for PR closeout per [`knowledge/workflow.md`](../../../../knowledge/workflow.md).

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`status: stable`, `plan_revision: 2`, `plan_commit: "9e85026a8"`, `last_verified_checkpoint: "182b1beef"`, `last_reviewed_commit: "182b1beef"`).
- **Progress**: `3/3` tasks completed (`182b1beef`); independently audited (2/2 `APPROVE`), `vertebra-bigquery` wheel rebuilt + `stubtest` passing, 7/7 `vertebra-db arrow_ffi`, 31/31 Rust lib, 23/23 Rust wire tests (including loopback gRPC TLS `ca_pem`), and 209/209 Python unit tests passing.
- **Upstream Blocker Review Notes**: Recorded for `google-cloud-bigquery = "=0.21.0"` / `google-cloud-gax-internal = "0.7.23"` / `tonic = "0.14.11"` (Storage Write `ca_pem` and Storage Read/Write `tls_profile="strict"` fail closed) in `database-driver-limitations.md`.

[^root-spec]: `.agents/bundles/specs/vdp-stacked-prs/spec.md` — Master stacked-PR roadmap, ArrowStreamSource contract, and Upstream Blocker Policy.
[^db-cargo]: `crates/vertebra-db/Cargo.toml` — `vertebra-db` `arrow-ffi` feature and `arrow-ipc` dependency.
[^db-arrow-ffi]: `crates/vertebra-db/src/arrow_ffi.rs::validate_ipc_record_batch` — Arrow IPC record-batch header validation and guarded stream decoding.
[^db-connection]: `crates/vertebra-db/src/connection.rs::CancelHandle` — Shared `CancelHandle` and `TransportError` primitives (lifted to `crates/vertebra-db/src/cancel.rs` in `ch02`).
[^bq-cargo]: `crates/vertebra-bigquery/Cargo.toml` — `vertebra-bigquery` crate features and dependencies.
[^bq-client]: `crates/vertebra-bigquery/src/client.rs::BigQueryClient` — BigQuery REST v2 and Storage Read/Write API v1 client.
[^bq-codec]: `crates/vertebra-bigquery/src/codec.rs::BigQueryQueryOptions` — BigQuery REST v2 payload encoding, response decoding, and options.
[^bq-arrow-ipc]: `crates/vertebra-bigquery/src/arrow_ipc.rs::ArrowAppendPlan` — BigQuery Storage Read SHM writer and Arrow append planner.
[^bq-lib]: `crates/vertebra-bigquery/src/lib.rs::SyncBigQueryClient` — PyO3 sync and async BigQuery client bindings.
[^bq-py-driver]: `python/vertebra/db/adapters/bigquery/driver.py::SyncBigQueryDriver` — Python sync and async BigQuery drivers and protocols.
