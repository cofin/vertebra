---
type: Task
id: "ch01-databricks:t15"
chapter_id: ch01-databricks
title: "Implement Thrift HTTP session and operation flow"
description: "Add ThriftHttpClient with HTTP transport, lazy session reuse, ExecuteStatement with directResults handling, polling, cancel, close, and 401 retry."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t14"
read_set:
  - "src/rs/vertebra-databricks/src/thrift_types.rs:1-140"
  - "src/rs/vertebra-databricks/src/thrift_decode.rs:1-120"
  - "src/rs/vertebra-databricks/src/rest_client.rs:1-80"
  - "src/rs/vertebra-databricks/tests/common/mod.rs:1-80"
files:
  - src/rs/vertebra-databricks/src/thrift_client.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/tests/databricks_thrift_tests.rs
estimated_loc: 300
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: tcliservice-idl
    resource: https://github.com/databricks/databricks-sql-python/blob/main/src/databricks/sql/thrift_api/TCLIService/ttypes.py
    title: "TCLIService RPC shapes and directResults"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Requirements REQ-12 and REQ-15"
tags:
  - databricks
  - thrift
  - http
  - rust
---

# Implement Thrift HTTP session and operation flow

## Objective & Scope Boundary

Add `src/thrift_client.rs` with `ThriftHttpClient`, which opens sessions and runs a statement to a terminal state over HTTP `POST` (`REQ-12`, `REQ-15`).

Add `pub mod thrift_client;` to `src/lib.rs`. Fetching further row sets belongs to `t16`.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/thrift_types.rs:1-140` — Encoders, `spark_parameters`, `TStatus::check`.
- `src/rs/vertebra-databricks/src/thrift_decode.rs:1-120` — `ExecuteStatementResp`, `DirectResults`, `OperationStatus`.
- `src/rs/vertebra-databricks/src/rest_client.rs:1-80` — `ca_pem` setup and `401` retry pattern.
- `src/rs/vertebra-databricks/tests/common/mod.rs:1-80` — Loopback harness.

## Symbol & Signature Contracts

- `pub struct ThriftClientConfig { endpoint_url: url::Url, default_catalog, default_schema, default_query_timeout_ms: Option<u64>, fetch_rows_per_rpc: i64 /* 10_000 */, ca_pem: Option<Vec<u8>>, user_agent: String }`.
- `pub struct ThriftOperation { handle: TOperationHandle, metadata: Option<ResultSetMetadata>, first_page: Option<FetchResultsPage>, closed_by_server: bool }`.
- `pub struct ThriftHttpClient`:
  - `pub fn new(config: ThriftClientConfig, token_source: TokenSource) -> Result<Self, DatabricksError>`.
  - `pub async fn run_statement(&self, sql: &str, opts: &DatabricksQueryOptions, active_op: &Arc<Mutex<Option<TOperationHandle>>>) -> Result<ThriftOperation, DatabricksError>`.
  - `pub(crate) async fn call(&self, body: Vec<u8>) -> Result<Bytes, DatabricksError>`.
  - `pub async fn cancel_operation(&self, op: &TOperationHandle) -> Result<(), DatabricksError>`.
  - `pub async fn close_operation(&self, op: &TOperationHandle) -> Result<(), DatabricksError>`.
  - `pub async fn close_session(&self) -> Result<(), DatabricksError>`.

## Edge Cases & Error Semantics

- **Transport:** every RPC posts to `endpoint_url` with `Content-Type: application/x-thrift`, `Accept: application/x-thrift`, `Authorization: Bearer <token>`, and `redirect::Policy::none()`. Sequence ids come from an `AtomicI32`.
- **401 retry:** on HTTP `401` with `is_refreshable()`, refresh once and retry once. Other non-2xx statuses read `X-Thriftserver-Error-Message` when present and return sanitized `Api`.
- **Session:** a `tokio::sync::Mutex<Option<TSessionHandle>>` holds the session; `OpenSession` runs lazily once. `INVALID_HANDLE` (`4`) clears the cached handle. `close_session` sends `CloseSession` once and clears the handle.
- **Execute:** send `encode_execute_statement_req` with `TSparkGetDirectResults { max_rows: fetch_rows_per_rpc, max_bytes: None }` and `spark_parameters(&opts.parameters)`. Store the handle in `active_op`.
- **directResults branch:**
  - `Finished` status: take `result_set_metadata` as `metadata` and `result_set` as `first_page`. `t16` consumes `first_page` once and does not fetch it again.
  - `close_operation` present: set `closed_by_server = true`, and no `CloseOperation` RPC is sent.
  - `Error`, `Canceled`, or `TimedOut` status: return `Thrift` with the status `sql_state` and message.
  - `Running`, or no `directResults`: poll as below.
- **Polling:** `GetOperationStatus` with backoff `100ms` to `2000ms`, then `GetResultSetMetadata` once on `Finished`. `first_page` stays `None`.
- **Timeout:** on `query_timeout_ms` expiry, send `CancelOperation` and `CloseOperation`, then return `Timeout`.
- **Errors after execute:** send a best-effort `CloseOperation` unless `closed_by_server`.

## Public-Seam Test Blueprint

In `tests/databricks_thrift_tests.rs`, a loopback server speaking `TBinaryProtocol` on `/sql/protocolv1/o/99/cluster-7`:

1. No `directResults`: `OpenSession` -> `ExecuteStatement` -> `GetOperationStatus` (`Running`, then `Finished`) -> `GetResultSetMetadata`.
2. Full `directResults` with `closeOperation`: no `GetOperationStatus`, `GetResultSetMetadata`, `FetchResults`, or `CloseOperation` RPC is sent, and `first_page` holds the rows.
3. Two statements reuse one session (one `OpenSession`).
4. `ExecuteStatement` with named and positional parameters carries field `1288` with the expected `TSparkParameter` values.
5. Error status (`status_code = 3`, `sql_state = "42P01"`) returns `Thrift` with the sqlstate and sends `CloseOperation`.
6. Timeout sends `CancelOperation` and `CloseOperation` and returns `Timeout`.
7. HTTP `401` refreshes the token once and retries.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --test databricks_thrift_tests --quiet
```

## Acceptance Criteria

- The `directResults` first row set is returned once and never refetched.
- All 7 scenarios pass with no external network access.

## Notes & Discoveries

None yet.

[^tcliservice-idl]: https://github.com/databricks/databricks-sql-python/blob/main/src/databricks/sql/thrift_api/TCLIService/ttypes.py — Generated `TCLIService` types.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Requirements REQ-12 and REQ-15.
