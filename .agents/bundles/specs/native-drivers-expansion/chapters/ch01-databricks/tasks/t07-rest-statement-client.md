---
type: Task
id: "ch01-databricks:t07"
chapter_id: ch01-databricks
title: "Implement Statement Execution REST v2.0 client and loopback tests"
description: "Add RestStatementClient for submit, polling, cancel, EXTERNAL_LINKS with stripped Authorization, INLINE fallback, and hyper loopback integration tests."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t06"
read_set:
  - "src/rs/vertebra-bigquery/tests/bigquery_wire_tests.rs:1-80"
  - "src/rs/vertebra-databricks/src/codec.rs:1-140"
  - "src/rs/vertebra-databricks/src/arrow_ipc.rs:1-90"
  - "src/rs/vertebra-databricks/src/token.rs:1-60"
files:
  - src/rs/vertebra-databricks/src/rest_client.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/tests/databricks_rest_tests.rs
estimated_loc: 245
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bigquery-wire-tests
    resource: src/rs/vertebra-bigquery/tests/bigquery_wire_tests.rs
    title: "Reference hyper loopback integration test harness"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Requirements REQ-10, REQ-11, and REQ-15"
tags:
  - databricks
  - rest
  - http
  - rust
---

# Implement Statement Execution REST v2.0 client and loopback tests

## Objective & Scope Boundary

Implement `RestStatementClient` for the Databricks Statement Execution REST API v2.0 over workspace `reqwest` `0.13` (`rustls` + `aws_lc_rs`), paired with a `hyper` loopback test suite (`REQ-10`, `REQ-11`, `REQ-15`).

Add `pub mod rest_client;` to `src/rs/vertebra-databricks/src/lib.rs`. Do not implement Thrift or PyO3 classes here.

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/tests/bigquery_wire_tests.rs:1-80` — `hyper` loopback server helper pattern.
- `src/rs/vertebra-databricks/src/codec.rs:1-140` — REST v2.0 request/response structs and `MAX_INLINE_BYTES`.
- `src/rs/vertebra-databricks/src/arrow_ipc.rs:1-90` — `decompress_lz4_frame`, `write_arrow_streams_to_shm`, and `arrow_streams_to_rows`.
- `src/rs/vertebra-databricks/src/token.rs:1-60` — `TokenSource::get_token`.

## Symbol & Signature Contracts

- `pub struct RestClientConfig`:
  - `pub base_url: url::Url` (e.g. `https://<host>` or loopback `http://127.0.0.1:<port>`).
  - `pub warehouse_id: String`
  - `pub default_catalog: Option<String>`
  - `pub default_schema: Option<String>`
  - `pub default_wait_timeout_secs: u64` (default `30`)
  - `pub default_query_timeout_ms: Option<u64>`
  - `pub default_disposition: ResultDisposition` (default `ExternalLinks`)
  - `pub ca_pem: Option<Vec<u8>>`
  - `pub user_agent: String`
- `pub struct RestStatementClient`:
  - `api_http: reqwest::Client` — authenticated warehouse calls only (custom `ca_pem` applied when provided, `redirect::Policy::none()` to prevent accidental cross-host credential forwarding).
  - `download_http: reqwest::Client` — presigned cloud storage URL downloads only (no default `Authorization`, custom redirect policy allowing up to `5` hops and stopping without forwarding `Authorization`).
  - `pub fn new(config: RestClientConfig, token_source: TokenSource) -> Result<Self, DatabricksError>`
  - `pub async fn execute_raw(&self, sql: &str, opts: &DatabricksQueryOptions, active_id: &Arc<Mutex<Option<String>>>) -> Result<RestExecutionOutcome, DatabricksError>`
  - `pub async fn cancel(&self, statement_id: &str) -> Result<(), DatabricksError>` (`POST /api/2.0/sql/statements/{statement_id}/cancel`).
- `pub enum RestExecutionOutcome`:
  - `ArrowStreams { metadata: StatementOutcomeMeta, streams: Vec<Bytes> }`
  - `InlineRows { metadata: StatementOutcomeMeta, rows: Vec<Vec<DatabricksCellValue>> }`
- `pub struct StatementOutcomeMeta`: `statement_id`, `schema`, `total_rows`, `total_byte_count`, `truncated`, `disposition`, `format`, `compression`.

## Edge Cases & Error Semantics

- **Submit:** Run `rewrite_positional_params_for_rest` when unnamed positional parameters are present so REST v2.0 receives only `:name` parameters. Send `POST {base_url}/api/2.0/sql/statements` with `Authorization: Bearer <token>`, `on_wait_timeout: "CONTINUE"`, and `wait_timeout: format_wait_timeout(...)`. For `ExternalLinks`, request `format: "ARROW_STREAM"` and `result_compression: "LZ4_FRAME"`. For `Inline`, request `format: "JSON_ARRAY"` (Databricks rejects `INLINE` with `ARROW_STREAM`).
- **Polling:** While `status.state` is `Pending` or `Running`, sleep with exponential backoff (`100ms`, doubling up to `2000ms`), respecting `query_timeout_ms`. Record `statement_id` inside `active_id` before polling and clear it on completion.
- **Timeout cancel:** If `query_timeout_ms` expires while polling, issue a best-effort `cancel(statement_id)` (bounded `5s` request timeout) before returning `DatabricksError::Timeout`.
- **Presigned download security:** Never set `Authorization` on `download_http`. When `ExternalLinkChunk.http_headers` is present, filter out every key matching `authorization` case-insensitively before applying headers. Follow up to `5` redirects manually or with `redirect::Policy::none()` loop so `Authorization` is guaranteed absent on every hop.
- **Expired presigned links:** On HTTP `403` or `404` during a presigned download, re-fetch `GET /api/2.0/sql/statements/{statement_id}/result/chunks/{chunk_index}` once for a fresh link and retry download once. Sanitize error messages on failure.
- **Chunk pagination:** Download every blob inside `result.external_links` (a single `chunk_index` can return multiple presigned links). Follow `next_chunk_internal_link` when present (relative to `base_url`) or `next_chunk_index` via `GET /api/2.0/sql/statements/{statement_id}/result/chunks/{idx}` until absent. Drive decompression strictly from response `manifest.result_compression`: decompress `"LZ4_FRAME"` via `decompress_lz4_frame`, and accept `"NONE"` or absent raw IPC bytes.
- **Inline fallback (`<= 25 MiB`):** When `opts.disposition` is `Inline`, verify `total_byte_count <= MAX_INLINE_BYTES` and return `DataError` if `truncated` or oversized. When `ExternalLinks` receives HTTP `400` or `501` reporting unsupported disposition, retry once with `Inline` if `opts.byte_limit.unwrap_or(MAX_INLINE_BYTES) <= MAX_INLINE_BYTES`. If server responds with `result.data_array` directly even on `ExternalLinks`, decode it as `InlineRows`.
- **401 retry:** On warehouse API calls only (never presigned storage calls), if HTTP `401` is returned and `token_source.is_refreshable()`, call `token_source.get_token(true)` once and retry once.

## Public-Seam Test Blueprint

In `src/rs/vertebra-databricks/tests/databricks_rest_tests.rs` using a local `hyper` loopback server:

1. Immediate `SUCCEEDED` with `EXTERNAL_LINKS` + 2 paginated `LZ4_FRAME`-compressed `ARROW_STREAM` chunks; assert concatenated Arrow rows and **zero `Authorization` header** on presigned link requests.
2. Presigned link returning `302 Found` redirect to a second loopback endpoint; assert `Authorization` is absent on both the initial request and the redirected request, and any `authorization` entry inside server-supplied `http_headers` is dropped.
3. Asynchronous polling (`PENDING` -> `RUNNING` -> `SUCCEEDED`) and `INLINE` `JSON_ARRAY` result decoding plus zero-row schema preservation.
4. `INLINE` fallback when `EXTERNAL_LINKS` returns HTTP `400` unsupported disposition; oversize error when `INLINE` exceeds `25 MiB` (`truncated: true`).
5. Explicit `cancel(statement_id)` calls `POST .../cancel`; query timeout triggers best-effort `POST .../cancel` and returns `DatabricksError::Timeout`.
6. Warehouse `401 Unauthorized` triggers one `force_refresh = true` callback call and succeeds on retry; presigned `403` re-fetches chunk metadata once and succeeds without exposing query signature tokens on final error.
7. Non-2xx storage error sanitizes `X-Amz-Signature` and `Bearer` values from the returned error string.

## Verification

Run the `hyper` loopback REST integration test suite.

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --test databricks_rest_tests --quiet
```

## Acceptance Criteria

- All 7 loopback test scenarios pass against `hyper` with zero external network access.
- Presigned cloud storage downloads never transmit `Authorization` headers across initial or redirected requests.
- `401` refresh retry runs at most once per request against the warehouse API only.

## Notes & Discoveries

- Using a manual `<= 5`-hop redirect loop over `redirect::Policy::none()` makes header exclusion across cross-origin 3xx redirects completely explicit and testable.

[^bigquery-wire-tests]: `src/rs/vertebra-bigquery/tests/bigquery_wire_tests.rs` — Reference loopback test harness.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Requirements REQ-10, REQ-11, and REQ-15.
