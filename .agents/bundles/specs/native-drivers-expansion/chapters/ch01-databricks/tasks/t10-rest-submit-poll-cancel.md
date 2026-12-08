---
type: Task
id: "ch01-databricks:t10"
chapter_id: ch01-databricks
title: "Implement REST submit, poll, and cancel"
description: "Add RestStatementClient submission, polling, cancellation, timeout cancel, 401 refresh retry, and the result_compression fallback, with a shared hyper loopback harness."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t09"
read_set:
  - "src/rs/vertebra-bigquery/tests/bigquery_wire_tests.rs:1-80"
  - "src/rs/vertebra-databricks/src/rest_models.rs:1-140"
  - "src/rs/vertebra-databricks/src/codec.rs:1-120"
  - "src/rs/vertebra-databricks/src/token.rs:1-60"
files:
  - src/rs/vertebra-databricks/src/rest_client.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/tests/common/mod.rs
  - src/rs/vertebra-databricks/tests/databricks_rest_tests.rs
estimated_loc: 300
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bigquery-wire-tests
    resource: src/rs/vertebra-bigquery/tests/bigquery_wire_tests.rs
    title: "Reference hyper loopback harness"
  - id: statement-api
    resource: https://docs.databricks.com/api/workspace/statementexecution
    title: "Statement Execution API submit, get, and cancel"
  - id: cleanup-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "PA-22 mutex poison recovery policy"
tags:
  - databricks
  - rest
  - http
  - rust
---

# Implement REST submit, poll, and cancel

## Objective & Scope Boundary

Add `src/rest_client.rs` with `RestStatementClient`, which submits a statement and waits for a terminal state (`REQ-10`, `REQ-15`) [^statement-api]. Add the shared `hyper` loopback harness used by every later Rust integration test [^bigquery-wire-tests].

Add `pub mod rest_client;` to `src/lib.rs`. Pooled presigned result download and pagination belong to `t11`.

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/tests/bigquery_wire_tests.rs:1-80` — Loopback server pattern [^bigquery-wire-tests].
- `src/rs/vertebra-databricks/src/rest_models.rs:1-140` — Request and response structs, `format_wait_timeout`.
- `src/rs/vertebra-databricks/src/codec.rs:1-120` — `DatabricksQueryOptions`, `rewrite_positional_params_for_rest`.
- `src/rs/vertebra-databricks/src/token.rs:1-60` — `TokenSource`.

## Symbol & Signature Contracts

- `pub struct RestClientConfig { base_url: url::Url, warehouse_id: String, default_catalog, default_schema, default_wait_timeout_secs: u64, default_query_timeout_ms: Option<u64>, default_disposition: ResultDisposition, ca_pem: Option<Vec<u8>>, user_agent: String }`.
- `pub struct RestStatementClient` holds `api_http: reqwest::Client` (`redirect::Policy::none()`, optional `ca_pem`), `TokenSource`, config, and `send_compression: AtomicBool` (starts `true`).
- `pub fn new(config: RestClientConfig, token_source: TokenSource) -> Result<Self, DatabricksError>`.
- `pub async fn submit_and_wait(&self, sql: &str, opts: &DatabricksQueryOptions, active_id: &Arc<Mutex<Option<String>>>) -> Result<StatementResponse, DatabricksError>` returns the `SUCCEEDED` response.
- `pub async fn get_chunk(&self, statement_id: &str, chunk_index: u64) -> Result<StatementResultData, DatabricksError>`.
- `pub async fn get_internal_link(&self, path: &str) -> Result<StatementResultData, DatabricksError>` resolves `next_chunk_internal_link` against `base_url`.
- `pub async fn cancel(&self, statement_id: &str) -> Result<(), DatabricksError>` posts `/api/2.0/sql/statements/{id}/cancel`.
- `pub fn api_http(&self) -> &reqwest::Client` and `pub fn ca_pem(&self) -> Option<&[u8]>` for `t11`.
- `tests/common/mod.rs`: `pub async fn spawn_loopback(handler) -> (SocketAddr, RequestLog)`, where `handler` maps `(method, path, headers, body)` to a response and `RequestLog` records every request.

## Edge Cases & Error Semantics

- **Submit:** positional parameters go through `rewrite_positional_params_for_rest`. `POST /api/2.0/sql/statements` sends `Authorization: Bearer <token>`, `on_wait_timeout: "CONTINUE"`, and `wait_timeout` from `format_wait_timeout` [^statement-api].
- **Dispositions:** `ExternalLinks` sends `format: "ARROW_STREAM"`; `Inline` sends `format: "JSON_ARRAY"`.
- **`result_compression` fallback:** `ExternalLinks` sends `result_compression: "LZ4_FRAME"` while `send_compression` is `true`. An HTTP `400` whose message names `result_compression` sets it to `false` and retries the submit once without the field.
- **Disposition fallback:** an HTTP `400` or `501` naming the disposition retries once with `Inline` when `byte_limit` is absent or `<= MAX_INLINE_BYTES`.
- **Polling:** while `Pending` or `Running`, `GET /api/2.0/sql/statements/{id}` with backoff from `100ms` doubling to `2000ms`. Store the id in `active_id` before polling and clear it on return.
- **Mutex poison policy (PA-22):** every `std::sync::Mutex::lock()` on `active_id` (and `RequestLog` in `tests/common/mod.rs`) recovers poison via `.unwrap_or_else(PoisonError::into_inner)` and never holds a lock across `.await` [^cleanup-spec].
- **Terminal states:** `Failed` returns `DatabricksError::Api` with `error_code`, `message`, and `sql_state`. An `INLINE` result above `25 MiB` arrives this way; the client does not truncate. `Canceled` returns `Cancelled`; `Closed` returns `Api`.
- **Timeout:** when `query_timeout_ms` expires, send a best-effort cancel (`5s` request timeout) and return `Timeout`.
- **401 retry:** on a warehouse API `401` with `is_refreshable()`, call `get_token(true)` once and retry once.

## Public-Seam Test Blueprint

In `tests/databricks_rest_tests.rs`:

1. `PENDING` -> `RUNNING` -> `SUCCEEDED` polling records and clears `active_id`.
2. Submit body carries `on_wait_timeout`, `wait_timeout`, `ARROW_STREAM`, and `result_compression: "LZ4_FRAME"`.
3. A `400` naming `result_compression` triggers one retry without the field; the next statement omits it too.
4. A `400` naming the disposition retries once with `INLINE` + `JSON_ARRAY`.
5. A `FAILED` status for an oversized `INLINE` result returns `Api` carrying the server message.
6. `cancel()` posts `.../cancel`; query timeout posts `.../cancel` and returns `Timeout`.
7. A `401` calls the `Custom` token source with `force_refresh = true` once and succeeds on retry.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --test databricks_rest_tests --quiet
```

## Acceptance Criteria

- All 7 loopback scenarios pass with no external network access.
- Every `std::sync::Mutex` lock recovers poison via `.unwrap_or_else(PoisonError::into_inner)`.
- The `401` retry and each `400` fallback run at most once per request.

## Notes & Discoveries

None yet.

[^bigquery-wire-tests]: `src/rs/vertebra-bigquery/tests/bigquery_wire_tests.rs` — Reference loopback harness.
[^statement-api]: https://docs.databricks.com/api/workspace/statementexecution — Statement Execution API reference.
[^cleanup-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — PA-22 mutex poison recovery policy.
