---
type: Task
id: "ch01-databricks:t11"
chapter_id: ch01-databricks
title: "Implement REST results and pooled presigned downloads"
description: "Add the pooled unauthenticated presigned downloader on RestStatementClient and REST result collection with 4-way concurrent prefetch streaming decompressed LZ4_FRAME chunks directly into ShmArrowStreamWriter."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t10"
read_set:
  - "src/rs/vertebra-databricks/src/rest_client.rs:1-120"
  - "src/rs/vertebra-databricks/src/rest_models.rs:1-140"
  - "src/rs/vertebra-databricks/src/arrow_ipc.rs:1-90"
  - "src/rs/vertebra-databricks/tests/common/mod.rs:1-80"
files:
  - src/rs/vertebra-databricks/src/download.rs
  - src/rs/vertebra-databricks/src/rest_client.rs
  - src/rs/vertebra-databricks/src/rest_results.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/tests/databricks_rest_links_tests.rs
estimated_loc: 300
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: statement-api
    resource: https://docs.databricks.com/api/workspace/statementexecution
    title: "External links, chunk pagination, and inline results"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Requirement REQ-11"
tags:
  - databricks
  - rest
  - security
  - rust
---

# Implement REST results and pooled presigned downloads

## Objective & Scope Boundary

Add `src/download.rs` (pooled presigned downloader shared with Thrift Cloud Fetch) and `src/rest_results.rs` (result collection, `RestStatementClient::execute_raw`, and streaming `RestStatementClient::execute_arrow_shm_raw`) (`REQ-11`, `REQ-15`) [^statement-api] [^root-spec].

Store one `downloader: PresignedDownloader` on `RestStatementClient` inside `src/rest_client.rs` (constructed once in `RestStatementClient::new` so the `reqwest::Client` connection pool is reused across all chunks and queries). Add `pub mod download;` and `pub mod rest_results;` to `src/lib.rs`.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/rest_client.rs:1-120` — `RestStatementClient`, `submit_and_wait`, `get_chunk`, `get_internal_link`.
- `src/rs/vertebra-databricks/src/rest_models.rs:1-140` — `ExternalLinkChunk`, `manifest_compression`, `decode_inline_rows`.
- `src/rs/vertebra-databricks/src/arrow_ipc.rs:1-90` — `decompress_lz4_frame`, `DatabricksArrowShmStream`.
- `src/rs/vertebra-databricks/tests/common/mod.rs:1-80` — Loopback harness.

## Symbol & Signature Contracts

- `pub const PRESIGNED_PREFETCH_CONCURRENCY: usize = 4;`
- `#[derive(Clone)] pub struct PresignedDownloader` wraps a single pooled `reqwest::Client` with `redirect::Policy::none()`, no default headers, and optional `ca_pem`.
- `pub fn new(ca_pem: Option<&[u8]>, user_agent: &str) -> Result<Self, DatabricksError>`.
- `pub async fn download(&self, url: &str, headers: Option<&HashMap<String, String>>) -> Result<Bytes, DownloadError>`, where `DownloadError` separates `Expired` (`403`/`404`) from other failures.
- `RestStatementClient` stores `downloader: PresignedDownloader` initialized once in `RestStatementClient::new` and exposes `pub(crate) fn downloader(&self) -> &PresignedDownloader`.
- `pub enum RestExecutionOutcome { ArrowStreams { metadata: StatementOutcomeMeta, streams: Vec<Bytes> }, InlineRows { metadata: StatementOutcomeMeta, rows: Vec<Vec<DatabricksCellValue>> } }`.
- `pub enum RestArrowShmOutcome { Shm { metadata: StatementOutcomeMeta, shm_name: String, byte_len: usize, row_count: usize, region: Arc<ShmRegion> }, InlineRows { metadata: StatementOutcomeMeta, rows: Vec<Vec<DatabricksCellValue>> } }`.
- `pub struct StatementOutcomeMeta { statement_id, schema, total_rows, total_byte_count, truncated, disposition, format, compression }`.
- `impl RestStatementClient`:
  - `pub async fn execute_raw(&self, sql, opts, active_id) -> Result<RestExecutionOutcome, DatabricksError>`
  - `pub async fn execute_arrow_shm_raw(&self, sql, opts, active_id) -> Result<RestArrowShmOutcome, DatabricksError>` streams decompressed chunks directly into `DatabricksArrowShmStream` (`ShmArrowStreamWriter`).

## Edge Cases & Error Semantics

- **Pooled downloader & bounded prefetch:** never construct a `PresignedDownloader` per query or per chunk; reuse `self.downloader()`. Download external links with 4-way bounded concurrency (`futures_util::stream::iter(...).map(...).buffered(PRESIGNED_PREFETCH_CONCURRENCY)` or `buffer_unordered(PRESIGNED_PREFETCH_CONCURRENCY)` ordered by chunk index) so chunks arrive in deterministic order while saturating storage throughput.
- **Streaming SHM write:** `execute_arrow_shm_raw` decompresses each completed chunk (when `manifest_compression(manifest) == "LZ4_FRAME"`) and feeds it immediately into `DatabricksArrowShmStream::append_compressed_or_raw`, appending raw IPC record-batch messages directly into `ShmArrowStreamWriter` without retaining all chunk buffers in memory.
- **No credentials on storage:** the downloader never sets `Authorization`. It drops any `authorization` key (case-insensitive) from link `http_headers`, which may be absent [^root-spec].
- **Redirects:** follow at most `5` hops manually; each hop is a fresh request with the filtered headers only. More hops return `Http`.
- **Pagination:** collect links from `result.external_links`, then follow `next_chunk_internal_link` or `next_chunk_index` via `t10` helpers until neither is present [^statement-api].
- **Decompression:** `manifest_compression(manifest)` decides. `"LZ4_FRAME"` uses `decompress_lz4_frame`; `"NONE"` or absent uses raw bytes.
- **Expired links:** on `Expired`, re-fetch that chunk once with `get_chunk` and retry the download once.
- **Inline:** `result.data_array` decodes with `decode_inline_rows`, including when `EXTERNAL_LINKS` was requested; follow `next_chunk_index` for later inline chunks.
- **Errors:** storage failures sanitize URLs and tokens with `sanitize_secret_text`.

## Public-Seam Test Blueprint

In `tests/databricks_rest_links_tests.rs`:

1. Two chunks, each with two `LZ4_FRAME` links (4+ links total), stream concurrently through the single pooled `PresignedDownloader` into both `execute_raw` and `execute_arrow_shm_raw` preserving chunk order; no storage request carries `Authorization`.
2. A `302` from storage to a second loopback path: neither hop carries `Authorization`, and an `authorization` entry in `http_headers` is dropped.
3. A manifest without `result_compression` returns raw IPC bytes unchanged.
4. A `403` on a link re-fetches the chunk once and succeeds.
5. A `500` from storage returns an error with `X-Amz-Signature` and `Bearer` values redacted.
6. `INLINE` `JSON_ARRAY` rows decode, and a zero-row result keeps the manifest schema.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --test databricks_rest_links_tests --quiet
```

## Acceptance Criteria

- `RestStatementClient` owns and reuses a single `PresignedDownloader` across all downloads.
- `EXTERNAL_LINKS` prefetch uses 4-way bounded concurrency and streams decompressed `LZ4_FRAME` chunks directly into `ShmArrowStreamWriter` on the SHM path.
- Presigned downloads never send `Authorization`, on the first request or any redirect, and all 6 scenarios pass.

## Notes & Discoveries

None yet.

[^statement-api]: https://docs.databricks.com/api/workspace/statementexecution — Statement Execution API reference.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Requirement REQ-11.
