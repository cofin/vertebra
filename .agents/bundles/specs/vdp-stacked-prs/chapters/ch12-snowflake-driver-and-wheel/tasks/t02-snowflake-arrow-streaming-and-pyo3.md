---
type: Task
id: "ch12:t02"
chapter_id: ch12-snowflake-driver-and-wheel
title: "Stream Snowflake Arrow chunks, ArrowStreamSource, and PyO3 bindings"
description: "Implement origin-isolated PresignedDownloader, gzip/zstd Arrow IPC chunk streaming into ArrowStreamSource and VTBARROW ShmArrowStreamWriter, PyO3 Sync/Async client and cursor bindings, and mock HTTP/Arrow Rust integration tests."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch12:t01"
read_set:
  - .agents/bundles/specs/vdp-stacked-prs/chapters/ch12-snowflake-driver-and-wheel/spec.md
  - crates/vertebra-databricks/src/download.rs
  - crates/vertebra-databricks/src/arrow_ipc.rs
  - crates/vertebra-databricks/src/lib.rs
  - crates/vertebra-db/src/arrow_shm.rs
  - crates/vertebra-db/src/connection.rs
files:
  - crates/vertebra-snowflake/src/download.rs
  - crates/vertebra-snowflake/src/arrow_ipc.rs
  - crates/vertebra-snowflake/src/arrow_stream.rs
  - crates/vertebra-snowflake/src/client.rs
  - crates/vertebra-snowflake/src/cursor.rs
  - crates/vertebra-snowflake/src/async_cursor.rs
  - crates/vertebra-snowflake/src/sync_client.rs
  - crates/vertebra-snowflake/src/async_client.rs
  - crates/vertebra-snowflake/src/lib.rs
  - crates/vertebra-snowflake/tests/it.rs
tests:
  - crates/vertebra-snowflake/src/download.rs
  - crates/vertebra-snowflake/src/arrow_ipc.rs
  - crates/vertebra-snowflake/tests/it.rs
estimated_loc: 1350
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T04:55:00Z"
commit: "6f2a8d320"
last_verified_commit: "6f2a8d320"
last_verified_at: "2027-01-02T05:14:00Z"
verification_evidence: "22/22 unit + 9/9 integration tests (presigned origin isolation, gzip/zstd bounds, VTBARROW SHM, ArrowStreamSource), stubtest PASS, 2/2 XHigh APPROVE"
sources:
  - id: dbx-download
    resource: repo:crates/vertebra-databricks/src/download.rs::PresignedDownloader
    title: "Origin-isolated unauthenticated presigned chunk downloader"
  - id: dbx-arrow-ipc
    resource: repo:crates/vertebra-databricks/src/arrow_ipc.rs::DatabricksArrowShmStream
    title: "Streaming multi-chunk Arrow IPC to VTBARROW SHM writer"
  - id: dbx-lib
    resource: repo:crates/vertebra-databricks/src/lib.rs::_databricks
    title: "Free-threaded PyO3 module registration and completion drainer naming"
  - id: db-arrow-shm
    resource: repo:crates/vertebra-db/src/arrow_shm.rs::ShmArrowStreamWriter
    title: "Shared VTBARROW ShmArrowStreamWriter and ArrowIpcDelivery primitives"
  - id: db-connection
    resource: repo:crates/vertebra-db/src/connection.rs::CancelHandle
    title: "Shared CancelHandle trait paired with ArrowStreamSource from ch02"
tags:
  - snowflake
  - arrow
  - shm
  - pyo3
  - streaming
---

# `ch12:t02` — Stream Snowflake Arrow Chunks, `ArrowStreamSource`, and PyO3 Bindings

## Objective & Scope Boundary

Implement Snowflake Arrow IPC result chunk retrieval and streaming in `crates/vertebra-snowflake/`:
1. Origin-isolated `PresignedDownloader` with bounded prefetch concurrency (`4`) and gzip/zstd decompression caps.
2. `SnowflakeArrowStream` implementing `vertebra_db::ArrowStreamSource` (defined in `ch02`) and `SnowflakeArrowShmStream` writing into `ShmArrowStreamWriter` (`/vtb-sf-*` `VTBARROW` SHM regions with inline fallback below `threshold_rows` / `64 KiB`).
3. Free-threaded PyO3 bindings (`#[cfg(feature = "pyo3")]`, `gil_used = false`) exposing `SyncSnowflakeClient`, `AsyncSnowflakeClient`, `SyncSnowflakeCursor`, and `AsyncSnowflakeCursor`.
4. Mock HTTP + Arrow IPC Rust integration tests in `crates/vertebra-snowflake/tests/it.rs`.

Python adapter modules, registry/DB-API/SQLAlchemy/SQLSpec wiring, and packaging manifests belong to `ch12:t03` and `ch12:t04`.

## Bounded Read Manifest

- `crates/vertebra-databricks/src/download.rs` — `PresignedDownloader`, redirect handling, and `Authorization` stripping [^dbx-download].
- `crates/vertebra-databricks/src/arrow_ipc.rs` — `DatabricksArrowShmStream`, schema compatibility check, and empty-schema IPC encoding [^dbx-arrow-ipc].
- `crates/vertebra-databricks/src/lib.rs` — `_databricks` PyO3 module registration (`gil_used = false`, `FREE_THREADED`, `__all__`) [^dbx-lib].
- `crates/vertebra-db/src/arrow_shm.rs` — `ShmArrowStreamWriter`, `ArrowIpcDelivery`, `parse_ipc_stream_frames`, and `next_shm_name` (migrated from `py_broker` in `ch01`) [^db-arrow-shm].
- `crates/vertebra-db/src/connection.rs` — `CancelHandle` paired with `ch02`'s `ArrowStreamSource` [^db-connection].

## Symbol & Signature Contracts

Refer to chapter [spec.md](../spec.md) for cross-cutting invariants. Implement these concrete symbols:

- **Origin-Isolated Downloader (`download.rs`)**:
  - `pub const PRESIGNED_PREFETCH_CONCURRENCY: usize = 4;`
  - `pub const MAX_PRESIGNED_REDIRECTS: usize = 5;`
  - `pub struct PresignedDownloader`: separate unauthenticated `reqwest::Client` (`redirect(Policy::none())`, custom `ca_pem`, optional `no_proxy` for loopback), `download(&self, url: &str, headers: Option<&HashMap<String, String>>) -> Result<Bytes, DownloadError>`. Strips any `authorization` key case-insensitively on initial request and across all manual redirect hops; classifies HTTP `403`/`404` as `DownloadError::Expired` [^dbx-download].
- **Decompression & `VTBARROW` SHM Stream (`arrow_ipc.rs`)**:
  - `pub const DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES: usize = 512 * 1024 * 1024;`
  - `pub fn decompress_arrow_chunk(payload: &[u8], encoding: ChunkCompression, max_bytes: usize) -> Result<Vec<u8>, SnowflakeError>`: supports `None`, `Gzip` (`flate2::read::GzDecoder::take(limit)`), and `Zstd` (`zstd::stream::read::Decoder` with `.take(limit)`), enforcing strict `<= max_bytes` bounds and rejecting empty or truncated streams.
  - `pub fn snowflake_schema_to_arrow(row_type: &[SnowflakeColumnMeta]) -> Result<Schema, SnowflakeError>`: maps Snowflake `fixed` (`Int64` when scale 0 / `Decimal128(p, s)` when scale > 0 or precision > 18), `real` (`Float64`), `boolean` (`Boolean`), `text` (`Utf8`), `binary` (`Binary`), `date` (`Date32`), `time` (`Time64(Nanosecond)`), `timestamp_ntz` (`Timestamp(Nanosecond, None)`), `timestamp_ltz`/`timestamp_tz` (`Timestamp(Nanosecond, Some("UTC"))`), and `variant`/`object`/`array` (`Utf8`).
  - `pub struct SnowflakeArrowShmStream`: appends decompressed Arrow IPC chunks (or inline base64 partition 0) into `ShmArrowStreamWriter` with `/vtb-sf-` prefix via `vertebra_db::arrow_shm::next_shm_name`, validating schema compatibility across partitions and emitting inline `ArrowIpcDelivery::Inline` when below `threshold_rows` and `64 KiB` [^dbx-arrow-ipc] [^db-arrow-shm].
- **Pure-Rust `ArrowStreamSource` (`arrow_stream.rs`, `client.rs`)**:
  - `pub struct SnowflakeArrowStream`: implements `vertebra_db::ArrowStreamSource` (from `ch02`) backed by a bounded `tokio::sync::mpsc::Receiver<Result<RecordBatch, TransportError>>` fed by a bounded-concurrency (`<= prefetch_concurrency`) partition download/decompress task, attaching `SnowflakeCancelHandle` (`CancelHandle`) so dropping or cancelling the stream aborts prefetching and cancels the remote Snowflake statement handle [^db-connection].
  - `pub struct SnowflakeClient`: pure-Rust async client owning `SnowflakeRestClient`, `PresignedDownloader`, and active `SnowflakeSessionContext`, exposing `execute_statement`, `query_rows`, `query_arrow_stream(&self, ...) -> Result<SnowflakeArrowStream, SnowflakeError>`, `select_to_arrow(&self, ..., threshold_rows: usize) -> Result<ArrowIpcDelivery, SnowflakeError>`, `stream_arrow_batches`, `cancel_statement`, `ping`, and `close`.
- **PyO3 Extension Module (`cursor.rs`, `async_cursor.rs`, `sync_client.rs`, `async_client.rs`, `lib.rs`)**:
  - Strictly gated under `#[cfg(feature = "pyo3")]`; `SNOWFLAKE_COMPLETION_DRAINER_ATTR = "_vertebra_snowflake_completion_drainer"`.
  - `#[pymodule(name = "_native", gil_used = false)] pub fn _snowflake(m: &Bound<'_, PyModule>) -> PyResult<()>`: calls `vertebra_db::runtime::configure_runtime` with `label: "snowflake"`, exports `FREE_THREADED`, `GIL_USED` (`false`), `__version__`, `SyncSnowflakeClient`, `AsyncSnowflakeClient`, `SyncSnowflakeCursor`, `AsyncSnowflakeCursor`, and `__all__` [^dbx-lib].
  - All blocking sync methods detach the GIL (`py.detach(...)`); async methods dispatch onto the Tokio runtime via `vertebra_db::py_async` with `SNOWFLAKE_COMPLETION_DRAINER_ATTR` and wire asyncio cancellation to `SnowflakeCancelHandle`.

## Edge Cases & Error Semantics

- **Zero-row and DDL/DML statements**: When a query returns 0 rows or no Arrow partition payload, construct a valid empty Arrow IPC stream from `snowflake_schema_to_arrow(&meta.row_type)` so `ArrowStreamSource` and `select_to_arrow` preserve column names and Arrow types.
- **Mixed inline + external partitions**: Snowflake returns partition 0 inline (`rowsetBase64` or JSON `data`) and partitions `1..N` as external chunk URLs or `GET /api/v2/statements/{handle}?partition=k` links; maintain strict partition ordering (`0, 1, ..., N-1`) even when concurrent prefetch finishes out of order.
- **Decompression bomb protection**: Read at most `max_bytes + 1` bytes from `GzDecoder` / `zstd::Decoder`; return `SnowflakeError::Codec` immediately upon exceeding `max_bytes` without allocating unbounded buffers.
- **Redirect credential isolation**: If a presigned chunk server responds with `302 Found` to another host, follow up to 5 hops with zero `Authorization` headers; reject hop 6 or missing `Location` with `SnowflakeError::Http`.
- **Closed client/cursor**: All operations after `close()` fail with `SnowflakeError::Closed` (`InterfaceError` in Python); repeated `close()` is idempotent.

## Public-Seam Test Blueprint

Add Rust integration tests in `crates/vertebra-snowflake/tests/it.rs` using an in-process `hyper` HTTP mock server:
1. `keypair_jwt_async_poll_and_multi_partition_arrow_stream`: submits via `KEYPAIR_JWT`, verifies RS256 signature on mock server, receives `202` then `200` with partition 0 inline base64 Arrow IPC + partition 1 gzip-compressed external URL + partition 2 zstd-compressed external URL; asserts `ArrowStreamSource` yields all rows in exact partition order with exact schema.
2. `presigned_downloader_strips_authorization_across_redirects`: verifies chunk requests and 302 redirect target never receive `Authorization` or Snowflake session tokens, while preserving non-auth chunk headers.
3. `decompress_chunk_enforces_size_limit_and_rejects_corrupt_streams`: verifies gzip and zstd bomb payloads exceeding `max_decompressed_chunk_bytes` and truncated payloads return `SnowflakeError::Codec`.
4. `select_to_arrow_delivers_inline_below_threshold_and_vtbarrow_shm_above`: verifies `ArrowIpcDelivery::Inline` vs `ArrowIpcDelivery::Shm` (`/vtb-sf-*`, valid `VTBARROW` header) and zero-row schema preservation.
5. `cancel_handle_cancels_in_flight_poll_and_stream`: verifies triggering `CancelHandle` issues `POST /api/v2/statements/{handle}/cancel` and terminates polling/streaming with `SnowflakeError::Cancelled`.
6. `pyo3_sync_and_async_clients_and_cursors_roundtrip` (`#[cfg(feature = "pyo3")]`): verifies `SyncSnowflakeClient`, `AsyncSnowflakeClient`, `SyncSnowflakeCursor`, `AsyncSnowflakeCursor`, `GIL_USED == false`, and `ArrowCursor` materialization over loopback mock.

## Verification

```bash
cargo fmt --all -- --check && cargo clippy -p vertebra-snowflake --all-targets -- -D warnings && cargo check -p vertebra-snowflake --no-default-features && cargo test -p vertebra-snowflake
```

## Acceptance Criteria

- `PresignedDownloader` enforces origin isolation across redirects and bounded prefetch concurrency (`<= 4`).
- Gzip and zstd Arrow IPC partitions stream into both `ArrowStreamSource` and `ShmArrowStreamWriter` (`VTBARROW`) without unbounded buffering.
- PyO3 sync/async clients and cursors compile with `gil_used = false`, `--no-default-features` compiles cleanly with zero `pyo3` symbols, and all tests in `crates/vertebra-snowflake/tests/it.rs` pass.

## Notes & Discoveries

- Ensure `ArrowStreamSource` implementation imports from `vertebra_db::arrow_stream::ArrowStreamSource` (contract defined in `ch02`) and reuses `vertebra_db::arrow_shm::next_shm_name` (migrated in `ch01`).

[^dbx-download]: `crates/vertebra-databricks/src/download.rs::PresignedDownloader` — Origin-isolated unauthenticated presigned chunk downloader.
[^dbx-arrow-ipc]: `crates/vertebra-databricks/src/arrow_ipc.rs::DatabricksArrowShmStream` — Streaming multi-chunk Arrow IPC to VTBARROW SHM writer.
[^dbx-lib]: `crates/vertebra-databricks/src/lib.rs::_databricks` — Free-threaded PyO3 module registration and completion drainer naming.
[^db-arrow-shm]: `crates/vertebra-db/src/arrow_shm.rs::ShmArrowStreamWriter` — Shared VTBARROW ShmArrowStreamWriter and ArrowIpcDelivery primitives.
[^db-connection]: `crates/vertebra-db/src/connection.rs::CancelHandle` — Shared CancelHandle trait paired with ArrowStreamSource from ch02.
