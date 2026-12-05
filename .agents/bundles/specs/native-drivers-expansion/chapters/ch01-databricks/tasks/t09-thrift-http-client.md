---
type: Task
id: "ch01-databricks:t09"
chapter_id: ch01-databricks
title: "Implement HiveServer2 Thrift over HTTP client and loopback tests"
description: "Add ThriftHttpClient for cluster-style HTTP paths over reqwest with session lifecycle, Arrow/columnar fetch, cancel, and hyper loopback tests."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t08"
read_set:
  - "src/rs/vertebra-databricks/src/thrift_types.rs:1-120"
  - "src/rs/vertebra-databricks/src/arrow_ipc.rs:1-90"
  - "src/rs/vertebra-databricks/src/rest_client.rs:1-80"
files:
  - src/rs/vertebra-databricks/src/thrift_client.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/tests/databricks_thrift_tests.rs
estimated_loc: 240
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Requirements REQ-12 and REQ-15"
tags:
  - databricks
  - thrift
  - http
  - rust
---

# Implement HiveServer2 Thrift over HTTP client and loopback tests

## Objective & Scope Boundary

Implement `ThriftHttpClient` executing HiveServer2 `TCLIService` RPCs over HTTP `POST` for cluster HTTP paths (`/sql/protocolv1/o/...`) and explicit Thrift mode, paired with a `hyper` loopback test suite (`REQ-12`, `REQ-15`).

Add `pub mod thrift_client;` to `src/rs/vertebra-databricks/src/lib.rs`. Do not add PyO3 bindings here.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/thrift_types.rs:1-120` — `TCLIService` encoders and decoders.
- `src/rs/vertebra-databricks/src/arrow_ipc.rs:1-90` — `decompress_lz4_frame` and SHM conversion helpers.
- `src/rs/vertebra-databricks/src/rest_client.rs:1-80` — `RestClientConfig` TLS `ca_pem` and `401` retry pattern.

## Symbol & Signature Contracts

- `pub struct ThriftClientConfig`:
  - `pub endpoint_url: url::Url` (full `https://<host><http_path>` or loopback `http://127.0.0.1:<port>/sql/protocolv1/o/...`).
  - `pub default_catalog: Option<String>`
  - `pub default_schema: Option<String>`
  - `pub default_query_timeout_ms: Option<u64>`
  - `pub fetch_rows_per_rpc: i64` (default `10_000`)
  - `pub ca_pem: Option<Vec<u8>>`
  - `pub user_agent: String`
- `pub enum ThriftExecutionOutcome`:
  - `ArrowStreams { schema: Vec<DatabricksColumnSchema>, streams: Vec<Bytes>, operation_id: String }`
  - `Rows { schema: Vec<DatabricksColumnSchema>, rows: Vec<Vec<DatabricksCellValue>>, operation_id: String }`
- `pub struct ThriftHttpClient`:
  - `pub fn new(config: ThriftClientConfig, token_source: TokenSource) -> Result<Self, DatabricksError>`
  - `pub async fn execute_raw(&self, sql: &str, opts: &DatabricksQueryOptions, active_op: &Arc<Mutex<Option<TOperationHandle>>>) -> Result<ThriftExecutionOutcome, DatabricksError>`
  - `pub async fn cancel_operation(&self, op: &TOperationHandle) -> Result<(), DatabricksError>`
  - `pub async fn close_session(&self) -> Result<(), DatabricksError>`

## Edge Cases & Error Semantics

- **HTTP transport:** Every RPC posts to `endpoint_url` with `Content-Type: application/x-thrift`, `Accept: application/x-thrift`, and `Authorization: Bearer <token>`, with `redirect::Policy::none()`.
- **401 retry:** On HTTP `401` with `token_source.is_refreshable()`, refresh token once (`force_refresh = true`) and retry once. Non-2xx responses inspect `X-Thriftserver-Error-Message` header if present, sanitize secrets, and return `DatabricksError::Api`.
- **Lazy session reuse:** Cache `TSessionHandle` inside `tokio::sync::Mutex<Option<TSessionHandle>>`. Open lazily on first query via `OpenSession`. Clear handle and call `CloseSession` on `close_session()`. If an RPC fails with `INVALID_HANDLE_STATUS` (`4`), drop cached session handle cleanly.
- **Polling and cleanup:** Submit `ExecuteStatement(run_async = true)`. Store `TOperationHandle` in `active_op`. Poll `GetOperationStatus` with exponential backoff (`100ms` to `2000ms`) honoring `query_timeout_ms`. Always issue best-effort `CloseOperation` when execution ends or fails, and call `CancelOperation` on timeout before returning `DatabricksError::Timeout`.
- **Arrow vs columnar results:** When `GetResultSetMetadata` provides `arrow_schema` and `FetchResults` returns `TSparkArrowBatch` entries, decompress `LZ4_FRAME` when `lz4_compressed` is true and combine schema plus batch bytes into Arrow IPC streams. When `FetchResults` returns `TSparkArrowResultLink` (Cloud Fetch) entries, download them through an unauthenticated redirect-safe `reqwest::Client` stripping `Authorization` on every hop and decompress when `lz4_compressed` is true. Forward `opts.parameters` through `encode_execute_statement_req` (`TSparkParameter` field `1288`). When `FetchResults` returns columnar `TColumn` vectors, decode via `tcolumns_to_rows`. Zero-row results return empty `streams`/`rows` with `schema` populated.
- **Monotonic sequence IDs:** Increment `AtomicI32` per RPC call.

## Public-Seam Test Blueprint

In `src/rs/vertebra-databricks/tests/databricks_thrift_tests.rs` using a `hyper` loopback server speaking `TBinaryProtocol` on `/sql/protocolv1/o/99/cluster-7`:

1. `OpenSession` -> `ExecuteStatement` -> `GetOperationStatus` (`RUNNING` then `FINISHED`) -> `GetResultSetMetadata` -> paginated `FetchResults` returning `TColumn` rows with nulls -> `CloseOperation` -> `CloseSession`.
2. Reuse of the same `TSessionHandle` across two consecutive queries (only one `OpenSession` RPC sent).
3. `TSparkArrowBatch` response with `LZ4_FRAME` compression produces valid Arrow IPC streams preserving schema and rows.
4. Zero-row `has_result_set = true` query preserves column schema metadata.
5. `TStatus` error reply (`status_code = 3`, `sql_state = "42P01"`) returns `DatabricksError::Thrift` with `sqlstate` preserved and still invokes `CloseOperation`.
6. Query timeout sends `CancelOperation` and `CloseOperation` and returns `DatabricksError::Timeout`.
7. HTTP `401` refreshes token callback once and retries the Thrift RPC.

## Verification

Run the `hyper` loopback Thrift integration test suite.

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --test databricks_thrift_tests --quiet
```

## Acceptance Criteria

- All 7 loopback Thrift tests pass against `hyper` with zero external network access.
- `application/x-thrift` content type and bearer auth are sent to the configured cluster HTTP path.
- Session reuse, `CloseOperation` cleanup, timeout `CancelOperation`, and `401` refresh retry all behave as specified.

## Notes & Discoveries

- Reusing `tokio::sync::Mutex` for the session handle avoids holding a lock across unrelated concurrent HTTP operations once cloned.

[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Requirements REQ-12 and REQ-15.
