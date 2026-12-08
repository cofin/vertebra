---
type: Task
id: "ch01-databricks:t16"
chapter_id: ch01-databricks
title: "Implement Thrift result fetching"
description: "Add the Thrift fetch loop consuming directResults and FetchResults pages with 4-way concurrent Cloud Fetch prefetch via ThriftHttpClient's pooled PresignedDownloader streaming into ShmArrowStreamWriter."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t15"
read_set:
  - "src/rs/vertebra-databricks/src/thrift_client.rs:1-120"
  - "src/rs/vertebra-databricks/src/thrift_decode.rs:1-120"
  - "src/rs/vertebra-databricks/src/download.rs:1-60"
  - "src/rs/vertebra-databricks/src/arrow_ipc.rs:1-90"
files:
  - src/rs/vertebra-databricks/src/thrift_fetch.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/tests/databricks_thrift_fetch_tests.rs
estimated_loc: 290
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: tcliservice-idl
    resource: https://github.com/databricks/databricks-sql-python/blob/main/src/databricks/sql/thrift_api/TCLIService/ttypes.py
    title: "TRowSet, TSparkArrowBatch, and TSparkArrowResultLink"
tags:
  - databricks
  - thrift
  - arrow
  - rust
---

# Implement Thrift result fetching

## Objective & Scope Boundary

Add `src/thrift_fetch.rs` with the fetch loop, `ThriftHttpClient::execute_raw`, and streaming `ThriftHttpClient::execute_arrow_shm_raw` (`REQ-12`, `REQ-15`) [^tcliservice-idl].

Add `pub mod thrift_fetch;` to `src/lib.rs`.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/thrift_client.rs:1-120` — `run_statement`, `downloader`, `ThriftOperation`, `call`, `close_operation`.
- `src/rs/vertebra-databricks/src/thrift_decode.rs:1-120` — `FetchResultsPage`, `TRowSetData`, `tcolumns_to_rows`.
- `src/rs/vertebra-databricks/src/download.rs:1-60` — `PresignedDownloader`, `PRESIGNED_PREFETCH_CONCURRENCY`.
- `src/rs/vertebra-databricks/src/arrow_ipc.rs:1-90` — `decompress_lz4_frame`, `DatabricksArrowShmStream`.

## Symbol & Signature Contracts

- `pub enum ThriftExecutionOutcome { ArrowStreams { schema: Vec<DatabricksColumnSchema>, streams: Vec<Bytes>, operation_id: String }, Rows { schema: Vec<DatabricksColumnSchema>, rows: Vec<Vec<DatabricksCellValue>>, operation_id: String } }`.
- `pub enum ThriftArrowShmOutcome { Shm { schema: Vec<DatabricksColumnSchema>, shm_name: String, byte_len: usize, row_count: usize, region: Arc<ShmRegion>, operation_id: String }, Rows { schema: Vec<DatabricksColumnSchema>, rows: Vec<Vec<DatabricksCellValue>>, operation_id: String } }`.
- `pub(crate) async fn fetch_all(client: &ThriftHttpClient, op: ThriftOperation) -> Result<ThriftExecutionOutcome, DatabricksError>`.
- `pub(crate) async fn fetch_all_to_shm(client: &ThriftHttpClient, op: ThriftOperation) -> Result<ThriftArrowShmOutcome, DatabricksError>` streams decompressed Arrow batches and Cloud Fetch links directly into `DatabricksArrowShmStream` (`ShmArrowStreamWriter`).
- `impl ThriftHttpClient`:
  - `pub async fn execute_raw(&self, sql, opts, active_op) -> Result<ThriftExecutionOutcome, DatabricksError>` calls `run_statement` then `fetch_all`.
  - `pub async fn execute_arrow_shm_raw(&self, sql, opts, active_op) -> Result<ThriftArrowShmOutcome, DatabricksError>` calls `run_statement` then `fetch_all_to_shm`.

## Edge Cases & Error Semantics

- **First page:** when `op.first_page` is `Some`, process it first. Send `FetchResults` only while the last page has `has_more_rows` [^tcliservice-idl].
- **Operations without a result set:** `has_result_set = false` returns empty `Rows` with no fetch.
- **Arrow batches:** prepend `metadata.arrow_schema` to each batch to form an IPC stream; decompress batch bytes first when `lz4_compressed`. On the SHM path, feed each decompressed batch straight into `DatabricksArrowShmStream` so raw IPC record-batch messages append directly without re-parsing.
- **Cloud Fetch links:** reuse `client.downloader()` (never allocate a new `PresignedDownloader` per query or link), prefetching links with 4-way bounded concurrency (`futures_util::stream::iter(...).map(...).buffered(PRESIGNED_PREFETCH_CONCURRENCY)` or `buffer_unordered(PRESIGNED_PREFETCH_CONCURRENCY)` ordered by link offset/index) with no `Authorization` and filtered `httpHeaders`. On the SHM path, stream each decompressed `LZ4_FRAME` link directly into `DatabricksArrowShmStream`.
- **Columns:** decode with `tcolumns_to_rows` and concatenate pages.
- **Zero rows:** return empty `streams`, empty `Rows`, or a zero-row schema-only SHM region preserving `schema` from metadata.
- **Close:** send `CloseOperation` after the last page unless `closed_by_server`; on fetch errors, send it best-effort and return the error.

## Public-Seam Test Blueprint

In `tests/databricks_thrift_fetch_tests.rs`:

1. `directResults` first page with `hasMoreRows = true`, then one `FetchResults` page: rows from both pages appear once, in order.
2. `TColumn` pages with nulls decode to `Rows`.
3. `TSparkArrowBatch` pages with `lz4Compressed = true` produce valid IPC streams and SHM regions with the expected rows.
4. Multiple `TSparkArrowResultLink` pages download concurrently through `client.downloader()` from loopback storage with no `Authorization` header and stream directly into `execute_arrow_shm_raw` preserving order.
5. A zero-row result keeps the column schema.
6. A `FetchResults` error still sends `CloseOperation`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --test databricks_thrift_fetch_tests --quiet
```

## Acceptance Criteria

- Cloud Fetch reuses `ThriftHttpClient`'s single pooled `PresignedDownloader` with 4-way bounded concurrent prefetch streaming directly into `ShmArrowStreamWriter`.
- No row set is fetched twice or lost, Cloud Fetch downloads never send `Authorization`, and all 6 scenarios pass.

## Notes & Discoveries

None yet.

[^tcliservice-idl]: https://github.com/databricks/databricks-sql-python/blob/main/src/databricks/sql/thrift_api/TCLIService/ttypes.py — Generated `TCLIService` types.
