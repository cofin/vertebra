---
type: Task
id: "ch10:t02"
chapter_id: ch10-bigquery-streaming-jobs-cancel
title: "Add backpressured read_table_stream, snapshot_time, offset resume, and gRPC TLS"
description: "Implement backpressured ArrowStreamSource BigQuery Storage Read over bounded mpsc with TableModifiers.snapshot_time, verified offset resume policy on transient gRPC failures, and gRPC ca_pem plus strict TLS handling."
status: stable
state: completed
priority: P0
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch10:t01"
read_set:
  - Cargo.toml
  - crates/vertebra-db/src/cancel.rs
  - crates/vertebra-db/src/arrow_ffi.rs
  - crates/vertebra-db/src/gcp.rs
  - crates/vertebra-bigquery/Cargo.toml
  - crates/vertebra-bigquery/README.md
  - crates/vertebra-bigquery/src/client.rs
  - crates/vertebra-bigquery/src/arrow_ipc.rs
  - crates/vertebra-bigquery/src/codec.rs
  - crates/vertebra-bigquery/src/errors.rs
  - crates/vertebra-bigquery/tests/bigquery_wire_tests.rs
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
files:
  - crates/vertebra-bigquery/Cargo.toml
  - crates/vertebra-bigquery/README.md
  - crates/vertebra-bigquery/src/client.rs
  - crates/vertebra-bigquery/src/arrow_ipc.rs
  - crates/vertebra-bigquery/src/codec.rs
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
tests:
  - crates/vertebra-bigquery/src/client.rs
  - crates/vertebra-bigquery/src/arrow_ipc.rs
  - crates/vertebra-bigquery/tests/bigquery_wire_tests.rs
estimated_loc: 420
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "182b1beef"
sources:
  - id: root-spec
    resource: repo:.agents/bundles/specs/vdp-stacked-prs/spec.md
    title: "ch02 ArrowStreamSource contract and Upstream Blocker Policy"
  - id: db-connection
    resource: repo:crates/vertebra-db/src/connection.rs::CancelHandle
    title: "Shared CancelHandle and TransportError trait contract (lifted to crates/vertebra-db/src/cancel.rs in ch02)"
  - id: db-arrow-ffi
    resource: repo:crates/vertebra-db/src/arrow_ffi.rs::read_ipc_meta_header
    title: "Arrow IPC encapsulated metadata header reader and validate_ipc_record_batch guard"
  - id: db-gcp
    resource: repo:crates/vertebra-db/src/gcp.rs::build_strict_tls_config
    title: "Shared GCP strict TLS rustls builder and gax_error_info status classifier"
  - id: bq-cargo
    resource: repo:crates/vertebra-bigquery/Cargo.toml
    title: "vertebra-bigquery dependencies requiring workspace tonic and google-cloud-wkt"
  - id: bq-client
    resource: repo:crates/vertebra-bigquery/src/client.rs::BigQueryClient
    title: "Storage Read/Write client builders and read_table_to_shm_arrow_with_compression"
  - id: bq-arrow-ipc
    resource: repo:crates/vertebra-bigquery/src/arrow_ipc.rs::write_read_rows_batches_to_shm
    title: "BigQuery Arrow IPC helpers and batch decoding"
  - id: bq-wire-tests
    resource: repo:crates/vertebra-bigquery/tests/bigquery_wire_tests.rs
    title: "Existing BigQuery wire and TLS integration test harness"
  - id: okf-limits
    resource: repo:.agents/bundles/knowledge/domains/data/database-driver-limitations.md
    title: "OKF database driver limitations chapter for Upstream Blocker Review Notes"
tags:
  - bigquery
  - storage-read
  - arrow-stream
  - backpressure
  - grpc-tls
---

# `ch10:t02` — Add Backpressured `read_table_stream`, `snapshot_time`, `offset` Resume, and gRPC TLS

## Objective & Scope Boundary

Replace buffered-only Storage Read access with a backpressured streaming reader (`BigQueryClient::read_table_stream`) implementing `ch02`'s `ArrowStreamSource`[^root-spec] over a bounded `tokio::sync::mpsc` channel across parallel `ReadStream` tasks using per-frame IPC decoding, wire `TableModifiers::new().set_snapshot_time(...)`, add verified per-stream `offset` resume on transient gRPC failures, and wire custom gRPC `ca_pem` plus `tls_profile="strict"` (failing closed with `Err(BigQueryError::InvalidArgument(...))` and an explicit Upstream Blocker Review Note in `database-driver-limitations.md` for either `ca_pem` or `tls_profile="strict"` if upgraded `google-cloud-gax` lacks the required hook).

Also inspect `crates/vertebra-db/src/cancel.rs` and `crates/vertebra-db/src/arrow_stream.rs` created by `ch02` before writing code so `BigQueryReadStream` matches the exact finalized `CancelHandle` and `ArrowStreamSource` signatures.

Out of scope: `DestinationTableRef`, `submit_query_job_and_wait`, `cancel_job`, and Python driver bindings (`ch10:t03`).

## Bounded Read Manifest

- `Cargo.toml` — workspace pins for `tonic`, `google-cloud-bigquery`, `google-cloud-gax`, and `google-cloud-wkt`.
- `crates/vertebra-db/src/cancel.rs` (lifted from `connection.rs` in `ch02`, re-exported from `vertebra_db::connection`) and `crates/vertebra-db/src/arrow_stream.rs` — `CancelHandle`, `TransportError`, and `ArrowStreamSource` definitions.
- `crates/vertebra-db/src/arrow_ffi.rs` — `read_ipc_meta_header` and `validate_ipc_record_batch` (`ch10:t01`).
- `crates/vertebra-db/src/gcp.rs` — `build_strict_tls_config`, `gax_error_info`, and `official_credentials`.
- `crates/vertebra-bigquery/Cargo.toml` and `crates/vertebra-bigquery/README.md` — add `tonic = { workspace = true }` and `google-cloud-wkt = { workspace = true }` to `[dependencies]`.
- `crates/vertebra-bigquery/src/{client.rs,arrow_ipc.rs,codec.rs,errors.rs}` — `storage_read()`, `storage_write()`, `read_table_to_shm_arrow_with_compression`, and error conversions.
- `crates/vertebra-bigquery/tests/bigquery_wire_tests.rs` — existing TLS and stub Read client tests.
- `.agents/bundles/knowledge/domains/data/database-driver-limitations.md` — BigQuery TLS limitation note.

## Symbol & Signature Contracts

Reference `ArrowStreamSource` in [`../spec.md`](../spec.md) and root [`spec.md`](../../../spec.md):

1. **Dependencies (`crates/vertebra-bigquery/Cargo.toml`)**:
   - Add `tonic = { workspace = true }` and `google-cloud-wkt = { workspace = true }` to `[dependencies]` in `crates/vertebra-bigquery/Cargo.toml`[^bq-cargo] (already in workspace `Cargo.toml`), and ensure the `vertebra-db` feature required for `ArrowStreamSource` (`CancelHandle`/`TransportError`) is enabled without requiring `pyo3`.
2. **Read Options & Resume Policy (`crates/vertebra-bigquery/src/codec.rs`)**:
   - `pub struct BigQueryReadResumePolicy { pub max_retries_per_stream: usize, pub initial_backoff: Duration, pub max_backoff: Duration }` with `Default` (`3`, `100ms`, `2s`).
   - `pub struct BigQueryReadStreamOptions`:
     - `pub selected_fields: Vec<String>`
     - `pub row_restriction: Option<String>`
     - `pub max_streams: i32` (default `4`)
     - `pub compression: BigQueryArrowCompression` (default `Lz4Frame`)
     - `pub snapshot_time_unix_micros: Option<i64>` (default `None`)
     - `pub channel_capacity: usize` (default `8`, clamped `>= 1`)
     - `pub resume_policy: BigQueryReadResumePolicy`
3. **Per-Frame Arrow Batch Decoding Helper (`crates/vertebra-bigquery/src/arrow_ipc.rs`)**:
   - `pub fn decode_storage_read_schema(serialized_schema: &[u8]) -> Result<SchemaRef, BigQueryError>` parses the `ReadSession.arrow_schema.serialized_schema` encapsulated FlatBuffer `Schema` message once via `read_ipc_meta_header`[^db-arrow-ffi] + `arrow_ipc::root_as_message` + `arrow_ipc::convert::fb_to_schema` (without panicking)[^bq-arrow-ipc].
   - `pub fn decode_storage_read_record_batch(schema: &SchemaRef, batch_bytes: &[u8]) -> Result<RecordBatch, BigQueryError>` (or a persistent per-stream `arrow_ipc::reader::StreamDecoder` seeded once with `serialized_schema`): parses each encapsulated `RecordBatch` frame directly via `read_ipc_meta_header`[^db-arrow-ffi] + `arrow_ipc::root_as_message`, validates the `RecordBatch` header and `BodyCompression` (`LZ4_FRAME` / `ZSTD` from `ch10:t01`) via `vertebra_db::arrow_ffi::validate_ipc_record_batch`, and decodes the body via `arrow_ipc::reader::read_record_batch` against the pre-decoded `SchemaRef` (or feeds the validated frame into a persistent `StreamDecoder`) instead of re-instantiating `StreamReader::try_new` per batch.
4. **Streaming Reader & Cancellation (`crates/vertebra-bigquery/src/client.rs`)**:
   - `pub struct BigQueryReadCancelHandle`: holds `Arc<AtomicBool>` cancelled flag + `tokio::sync::Notify` (or `Mutex<Vec<tokio::task::AbortHandle>>`) implementing `vertebra_db::cancel::CancelHandle` (lifted into `crates/vertebra-db/src/cancel.rs` in `ch02` and re-exported at `vertebra_db::connection::CancelHandle`[^db-connection]).
   - `pub struct BigQueryReadStream`: holds `SchemaRef`, `tokio::sync::mpsc::Receiver<Result<RecordBatch, TransportError>>`, `Arc<BigQueryReadCancelHandle>`, and drop abort guard; implements `ArrowStreamSource` (`schema()`, `poll_next_batch()`, `cancel_handle()`).
   - `BigQueryClient::read_table_stream(&self, project_id: &str, dataset_id: &str, table_id: &str, options: BigQueryReadStreamOptions) -> Result<BigQueryReadStream, BigQueryError>` on `BigQueryClient`[^bq-client] implements:
     - Builds `CreateReadSession` with `selected_fields`, `row_restriction`, `arrow_serialization_options`, and when `snapshot_time_unix_micros` is `Some(us)` sets `req_session = req_session.set_table_modifiers(bq_model::read_session::TableModifiers::new().set_snapshot_time(wkt_timestamp_from_micros(us)?))`.
     - Also wire optional `snapshot_time_unix_micros` support into `read_table_to_shm_arrow_with_options` (keeping existing `read_table_to_shm_arrow` / `read_table_to_shm_arrow_with_compression` signatures intact by delegating to the shared session-builder helper!).
     - Decodes `SchemaRef` once from `session.arrow_schema`; if `session.streams.is_empty()`, returns an immediately empty `BigQueryReadStream` carrying that schema.
     - Spawns one Tokio task per `ReadStream` sending decoded `RecordBatch` values into the bounded `tokio::sync::mpsc::channel(channel_capacity)`.
     - **Offset resume policy**: each stream worker tracks `cumulative_rows_read: i64 = 0`. When `reader.next().await` yields a batch, add `resp.row_count.max(0)` to `cumulative_rows_read` (verifying non-negative row count) before sending downstream. On error, inspect `gax_error_info(&err)`[^db-gcp] — if retryable (`code` in `{14 /* UNAVAILABLE */, 13 /* INTERNAL */, 8 /* RESOURCE_EXHAUSTED */}`) and `attempt < resume_policy.max_retries_per_stream`, sleep capped exponential backoff (interruptible by cancel) and reopen `read.read_rows().set_read_stream(stream_name).set_offset(cumulative_rows_read).into_reader()`. On retry exhaustion or non-retryable error, send `Err(TransportError::...)` and terminate all sibling stream tasks.
5. **Custom gRPC `ca_pem` & `tls_profile="strict"` (`crates/vertebra-bigquery/src/client.rs`)**:
   - Extract helper `build_grpc_tls_extension(&self) -> Result<Option<tonic::transport::ClientTlsConfig>, BigQueryError>`:
     - Inspect upgraded `google-cloud-gax` / `tonic` for both a working `with_extension(tonic::transport::ClientTlsConfig)` hook (for `ca_pem`) and a custom `rustls::ClientConfig` hook (for `tls_profile="strict"`).
     - When `self.config.tls_profile == TlsProfile::Strict`: if upgraded crate supports custom `rustls::ClientConfig`, wire `build_strict_tls_config(self.config.ca_pem.as_deref())`; otherwise fail closed by returning `Err(BigQueryError::InvalidArgument("BigQuery Storage Read/Write gRPC clients do not yet support tls_profile='strict' because upstream google-cloud-gax/tonic omits custom rustls::ClientConfig; use tls_profile='compatible' for Storage API calls"))` from `storage_read()` and `storage_write()` (preserving REST v2 `tls_profile="strict"`) and record an **Upstream Blocker Review Note** in [`database-driver-limitations.md`](../../../../../knowledge/domains/data/database-driver-limitations.md)[^okf-limits].
     - When `self.config.ca_pem` is `Some(ref pem)`: if upgraded `google-cloud-gax` exposes a working `ClientTlsConfig` hook, build `tonic::transport::ClientTlsConfig::new().with_webpki_roots().ca_certificate(tonic::transport::Certificate::from_pem(pem.clone()))` and pass via `.with_extension(tls_cfg)` on BOTH `Read::builder()` and `Write::builder()`. If upgraded `google-cloud-gax` lacks a working `ClientTlsConfig` hook (or ignores the extension on gRPC channels), apply the same Upstream Honesty fail-closed guard — return `Err(BigQueryError::InvalidArgument("BigQuery Storage Read/Write gRPC clients do not support custom ca_pem because upstream google-cloud-gax lacks a working ClientTlsConfig hook"))` from `storage_read()` and `storage_write()` — and record an explicit **Upstream Blocker Review Note** in [`database-driver-limitations.md`](../../../../../knowledge/domains/data/database-driver-limitations.md)[^okf-limits].
   - Update `BigQueryClientConfig` doc comments and `crates/vertebra-bigquery/README.md` to reflect verified gRPC `ca_pem` and `tls_profile="strict"` behavior accurately.

## Edge Cases & Error Semantics

| Case | Behavior | Expected Result |
| --- | --- | --- |
| Slow consumer with `channel_capacity = 1` across 2 parallel streams producing 10 batches | `mpsc::Sender::send().await` blocks producers once channel is full | Peak queued batches `<= channel_capacity + active_streams`; all rows delivered without OOM |
| Consumer drops `BigQueryReadStream` or calls `cancel_handle().cancel()` mid-stream | Abort handles cancel spawned `ReadRows` tasks immediately | Subsequent `poll_next_batch` stops cleanly; zero leaked Tokio tasks |
| `ReadRows` stream fails with gRPC `UNAVAILABLE` after emitting 3 rows | Worker reconnects with `.set_offset(3)` and continues streaming remaining rows | Consumer receives exact remaining rows with zero duplicates and zero drops |
| `ReadRows` stream fails with `PERMISSION_DENIED` or exhausts `max_retries_per_stream` | No retry on non-transient code; stops siblings on terminal error | Consumer receives `Err(TransportError)` with gRPC error details |
| `ReadSession` returns 0 streams (empty table) | Valid Arrow schema, no worker tasks spawned | `stream.schema()` populated; first `poll_next_batch` returns `Poll::Ready(None)` |
| `snapshot_time_unix_micros` out of `wkt::Timestamp` range | Validated before `CreateReadSession` | Returns `Err(BigQueryError::InvalidArgument(_))` |
| `ca_pem` set with custom self-signed CA for loopback Storage gRPC endpoint | Wired via `Read::builder().with_extension(ClientTlsConfig)` / `Write::builder().with_extension(ClientTlsConfig)` when supported upstream; fails closed with `Err(BigQueryError::InvalidArgument(...))` + Upstream Blocker Review Note if `google-cloud-gax` lacks a working `ClientTlsConfig` hook | Custom CA accepted by gRPC TLS handshake (or fail-closed error + review note if blocked upstream); invalid `ca_pem` still rejected in `BigQueryClient::new` |
| `tls_profile="strict"` invoked on Storage Read/Write when upstream lacks custom `rustls::ClientConfig` | Fail closed in `storage_read()` / `storage_write()` while keeping REST `tls_profile="strict"` intact | Returns `BigQueryError::InvalidArgument` + Upstream Blocker Review Note recorded |

## Public-Seam Test Blueprint

1. **Compressed batch decoding tests (`crates/vertebra-bigquery/src/arrow_ipc.rs`)**: Encode schema + `LZ4_FRAME` and `ZSTD` compressed `RecordBatch` frames, decode through `decode_storage_read_schema` and `decode_storage_read_record_batch`, and assert exact row/column parity.
2. **Backpressure, cancellation, `snapshot_time`, and `offset` resume stub tests (`crates/vertebra-bigquery/tests/bigquery_wire_tests.rs`)**:
   - Extend `bigquery_wire_tests.rs`[^bq-wire-tests] by injecting a stub `Read` via `BigQueryClient::with_read_client` returning multiple `ReadStream`s with `LZ4_FRAME` and `ZSTD` batches; verify `BigQueryReadStream` (`ArrowStreamSource`) enforces `channel_capacity = 1` backpressure (blocking producer until consumer polls) and aborts tasks on `cancel_handle().cancel()` and drop.
   - Assert `CreateReadSessionRequest` carries `read_session.table_modifiers.snapshot_time` matching `snapshot_time_unix_micros`.
   - Inject a stub `Read` that fails with `Status::unavailable` after yielding 2 rows on `offset = 0`, assert the client re-issues `ReadRowsRequest` with `offset = 2`, and verify exact concatenated rows without duplicates; also assert non-retryable `PERMISSION_DENIED` surfaces immediately without retry.
3. **gRPC `ca_pem` & `tls_profile="strict"` tests (`crates/vertebra-bigquery/tests/bigquery_wire_tests.rs`)**:
   - Spawn a local TLS server using `rcgen` + `tokio-rustls`, verify `Read` / `Write` client construction and handshake path honors `ca_pem` via `with_extension(ClientTlsConfig)` (and rejects untrusted CA without `ca_pem`), and assert fail-closed behavior (or strict TLS 1.3 handshake if supported upstream) when `tls_profile = TlsProfile::Strict` calls `read_table_stream` / `append_arrow_stream`.

## Verification

```bash
cargo check -p vertebra-bigquery --no-default-features && cargo test -p vertebra-bigquery && cargo clippy -p vertebra-bigquery --all-targets -- -D warnings
```

## Acceptance Criteria

- [x] `BigQueryClient::read_table_stream` implements `ArrowStreamSource` backed by a bounded `tokio::sync::mpsc` channel with working `CancelHandle` (`crates/vertebra-db/src/cancel.rs`) and drop cleanup, using per-frame IPC decoding (`read_ipc_meta_header` / `arrow_ipc::root_as_message` -> `validate_ipc_record_batch` -> `arrow_ipc::reader::read_record_batch` or persistent `StreamDecoder`) instead of re-instantiating `StreamReader::try_new` per batch.
- [x] `TableModifiers::new().set_snapshot_time(...)` is wired for Storage Read sessions.
- [x] Per-stream `offset` resume recovers from transient gRPC `UNAVAILABLE` errors up to `max_retries_per_stream` without duplicating or dropping rows, verified by stub tests.
- [x] Custom `ca_pem` is wired into both `Read::builder()` and `Write::builder()` via `with_extension(tonic::transport::ClientTlsConfig)` if supported upstream, or fails closed with `Err(BigQueryError::InvalidArgument(...))` + Upstream Blocker Review Note in `database-driver-limitations.md` if upgraded `google-cloud-gax` lacks a working `ClientTlsConfig` hook.
- [x] `tls_profile="strict"` on Storage Read/Write gRPC either wires custom `rustls::ClientConfig` (if supported upstream) or fails closed with `Err(BigQueryError::InvalidArgument(...))` + Upstream Blocker Review Note in `database-driver-limitations.md`, while REST `tls_profile="strict"` tests stay green.
- [x] Both `--no-default-features` pure-Rust compilation and `cargo test -p vertebra-bigquery` pass cleanly.

## Upstream Blocker Review Notes

- Storage Read custom `ca_pem` is supported on HTTPS endpoints via `Read::builder().with_extension(tonic::transport::ClientTlsConfig)` (`google-cloud-bigquery = "=0.21.0"`, `google-cloud-gax-internal = "0.7.23"`).
- Storage Write `Write::builder()` keeps `config: gaxi::options::ClientConfig` `pub(super)` and omits `with_extension(...)`; `storage_write()` fails closed on HTTPS endpoints when `ca_pem` is set.
- Neither `google-cloud-gax-internal 0.7.23` nor `tonic 0.14.11::transport::ClientTlsConfig` accepts a custom `rustls::ClientConfig`; both `storage_read()` and `storage_write()` fail closed under `TlsProfile::Strict` while REST v2 enforces full `TlsProfile::Strict`. Recorded in `.agents/bundles/knowledge/domains/data/database-driver-limitations.md`.

## Notes & Discoveries

- Inspect `crates/vertebra-db/src/cancel.rs` and `crates/vertebra-db/src/arrow_stream.rs` (landed by `ch02`) for the exact `CancelHandle`, `ArrowStreamSource`, and `TransportError` paths and signatures before implementing `BigQueryReadStream`.
- Verify exact `google-cloud-gax` extension method signature (`with_extension(ClientTlsConfig)`) and whether upgraded `google-cloud-bigquery` `Read::read_rows().into_reader()` already performs internal `offset` resumption or surfaces `UNAVAILABLE`; document verified behavior and any upstream `ca_pem` or strict-TLS blocker here and in `.agents/bundles/knowledge/domains/data/database-driver-limitations.md`.

[^root-spec]: `.agents/bundles/specs/vdp-stacked-prs/spec.md`
[^db-connection]: `crates/vertebra-db/src/connection.rs::CancelHandle`
[^db-arrow-ffi]: `crates/vertebra-db/src/arrow_ffi.rs::read_ipc_meta_header`
[^db-gcp]: `crates/vertebra-db/src/gcp.rs::build_strict_tls_config`
[^bq-cargo]: `crates/vertebra-bigquery/Cargo.toml`
[^bq-client]: `crates/vertebra-bigquery/src/client.rs::BigQueryClient`
[^bq-arrow-ipc]: `crates/vertebra-bigquery/src/arrow_ipc.rs::write_read_rows_batches_to_shm`
[^bq-wire-tests]: `crates/vertebra-bigquery/tests/bigquery_wire_tests.rs`
[^okf-limits]: `.agents/bundles/knowledge/domains/data/database-driver-limitations.md`
