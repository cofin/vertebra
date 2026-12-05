---
type: Task
id: "ch01-databricks:t05"
chapter_id: ch01-databricks
title: "Implement REST v2.0 models, path router, and JSON codec"
description: "Add Statement Execution REST API v2.0 serde models, HTTP path routing between warehouse and cluster paths, inline row decoding, and parameter parsing."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t04"
read_set:
  - "src/rs/vertebra-bigquery/src/codec.rs:1-120"
  - "src/rs/vertebra-databricks/src/errors.rs:1-80"
  - "src/rs/vertebra-databricks/src/lib.rs:1-30"
files:
  - src/rs/vertebra-databricks/src/codec.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/src/codec.rs
estimated_loc: 235
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bigquery-codec
    resource: src/rs/vertebra-bigquery/src/codec.rs
    title: "Reference cell value, schema, and parameter JSON codec"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Requirements REQ-10, REQ-11, and REQ-12"
tags:
  - databricks
  - codec
  - rest
  - rust
---

# Implement REST v2.0 models, path router, and JSON codec

## Objective & Scope Boundary

Create `src/rs/vertebra-databricks/src/codec.rs` containing Statement Execution REST v2.0 request/response models, HTTP path parsing for SQL warehouse versus cluster paths, inline `JSON_ARRAY` cell decoding, and parameter JSON parsing (`REQ-10`, `REQ-11`, `REQ-12`).

Add `pub mod codec;` to `src/rs/vertebra-databricks/src/lib.rs`. Do not perform network I/O or Arrow IPC framing here.

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/src/codec.rs:1-120` — `BigQueryCellValue`, field schema, and parameter JSON parsing conventions.
- `src/rs/vertebra-databricks/src/errors.rs:1-80` — `DatabricksError` variants.
- `src/rs/vertebra-databricks/src/lib.rs:1-30` — Module registration.

## Symbol & Signature Contracts

- Constants:
  - `pub const MAX_INLINE_BYTES: u64 = 25 * 1024 * 1024;` (`26_214_400` bytes).
  - `pub const DEFAULT_WAIT_TIMEOUT_SECS: u64 = 30;`
  - `pub const MIN_NONZERO_WAIT_TIMEOUT_SECS: u64 = 5;`
  - `pub const MAX_WAIT_TIMEOUT_SECS: u64 = 50;`
- `#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)] pub enum ProtocolMode { #[default] Auto, Rest, Thrift }` with `parse(&str) -> Result<Self, DatabricksError>`.
- `#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)] pub enum ResultDisposition { #[default] ExternalLinks, Inline }` with `parse(&str)` and `as_api_str(&self) -> &'static str`.
- `#[derive(Clone, Debug, PartialEq, Eq)] pub enum HttpPathTarget`:
  - `Warehouse { warehouse_id: String, http_path: String }`
  - `Cluster { org_id: String, cluster_id: String, http_path: String }`
  - `CustomThrift { http_path: String }`
  - `pub fn parse_http_path(http_path: &str, explicit_warehouse_id: Option<&str>, protocol: ProtocolMode) -> Result<HttpPathTarget, DatabricksError>`
- `#[derive(Clone, Debug, PartialEq)] pub enum DatabricksCellValue`:
  - `Null`, `Bool(bool)`, `Int64(i64)`, `Float64(f64)`, `String(String)`, `Bytes(Vec<u8>)`, `Json(String)`.
- `#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)] pub struct DatabricksColumnSchema`:
  - `pub name: String`, `pub type_name: String`, `pub type_text: String`, `pub position: usize`, `pub type_precision: Option<i64>`, `pub type_scale: Option<i64>`, `pub nullable: bool`.
- `#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)] pub struct DatabricksParameter`:
  - `pub name: Option<String>`, `pub value: Option<String>`, `pub param_type: Option<String>` (serialized with `#[serde(rename = "type", skip_serializing_if = "Option::is_none")]`).
- `#[derive(Clone, Debug, Default)] pub struct DatabricksQueryOptions`:
  - `pub catalog: Option<String>`, `pub schema: Option<String>`, `pub wait_timeout_secs: Option<u64>`, `pub query_timeout_ms: Option<u64>`, `pub disposition: Option<ResultDisposition>`, `pub byte_limit: Option<u64>`, `pub row_limit: Option<u64>`, `pub parameters: Vec<DatabricksParameter>`.
- `#[derive(Clone, Debug, Default)] pub struct DatabricksQueryResult`:
  - `pub columns: Vec<String>`, `pub schema: Vec<DatabricksColumnSchema>`, `pub rows: Vec<Vec<DatabricksCellValue>>`, `pub total_rows: u64`, `pub total_byte_count: Option<u64>`, `pub truncated: bool`, `pub statement_id: Option<String>`, `pub num_dml_affected_rows: Option<i64>`, `pub disposition: String`, `pub format: String`, `pub compression: Option<String>`.
- REST v2.0 serde structs: `StatementRequest` (including `result_compression: Option<String>` set to `Some("LZ4_FRAME")` for `ExternalLinks`), `StatementResponse`, `StatementStatus`, `StatementServiceError`, `StatementState` (`Pending`, `Running`, `Succeeded`, `Failed`, `Canceled`, `Closed`), `StatementManifest` (including `result_compression: Option<String>`), `StatementSchema`, `StatementColumnInfo`, `StatementResultData` (including `next_chunk_internal_link: Option<String>`), `ExternalLinkChunk` (including `http_headers: Option<HashMap<String, String>>`, `expiration: Option<String>`, `chunk_index: u64`, `row_count: Option<u64>`, `byte_count: Option<u64>`, `next_chunk_index: Option<u64>`, `next_chunk_internal_link: Option<String>`).
- Helper functions:
  - `pub fn format_wait_timeout(secs: u64) -> Result<String, DatabricksError>` (accepts `0` or `5..=50`, rejects `1..=4` and `> 50` with `InvalidArgument`).
  - `pub fn rewrite_positional_params_for_rest(sql: &str, params: &[DatabricksParameter]) -> Result<(String, Vec<DatabricksParameter>), DatabricksError>` (rewrites unquoted `?` markers outside string literals, quoted identifiers, and `--` / `/* */` comments to synthetic `:vtb_p0`, `:vtb_p1`, ... and assigns matching `name` values because `/api/2.0/sql/statements` accepts named `:name` parameters only; rejects arity mismatches with `InvalidArgument`).
  - `pub fn parse_parameters_json(raw: &str) -> Result<Vec<DatabricksParameter>, DatabricksError>`
  - `pub fn decode_inline_rows(schema: &[DatabricksColumnSchema], data_array: &[Vec<Option<String>>]) -> Result<Vec<Vec<DatabricksCellValue>>, DatabricksError>` (decodes `BOOLEAN`, `BYTE`/`SHORT`/`INT`/`LONG`, `FLOAT`/`DOUBLE`, `BINARY` base64, `ARRAY`/`MAP`/`STRUCT` as `Json`, and `STRING`/`DECIMAL`/`DATE`/`TIMESTAMP`/`TIMESTAMP_NTZ`/`INTERVAL` as `String`; `None` becomes `Null`).
  - `pub fn extract_dml_rowcount(schema: &[DatabricksColumnSchema], rows: &[Vec<DatabricksCellValue>]) -> Option<i64>` (reads `num_affected_rows` or `num_inserted_rows` single-row DML reply metadata when present).

## Edge Cases & Error Semantics

- `parse_http_path` trims whitespace, normalizes missing leading `/`, and strips trailing `/`.
- Warehouse patterns recognized: `/sql/1.0/endpoints/<id>` and `/sql/1.0/warehouses/<id>` where `<id>` is non-empty alphanumeric/hyphen/underscore with no extra segments.
- Cluster pattern recognized: `/sql/protocolv1/o/<org_id>/<cluster_id>` where both segments are non-empty.
- If `protocol == Rest` on a cluster path with no `explicit_warehouse_id`, return `DatabricksError::InvalidArgument`.
- If `explicit_warehouse_id` is supplied alongside an empty `http_path`, synthesize `/sql/1.0/warehouses/<id>`.
- `decode_inline_rows` rejects rows whose length differs from `schema.len()` with `DatabricksError::Codec`.
- Reject invalid `BOOLEAN` or integer strings in `decode_inline_rows` with `DatabricksError::Codec`.

## Public-Seam Test Blueprint

- Path parsing: `/sql/1.0/endpoints/abc123`, `/sql/1.0/warehouses/wh-9`, `sql/protocolv1/o/12345/0102-abc`, cluster path with forced `Rest` (errors), cluster path with explicit `warehouse_id` (selects `Warehouse`), custom `/sql/2.0/custom` with `Thrift` vs `Auto`.
- `format_wait_timeout`: `0` -> `"0s"`, `5` -> `"5s"`, `50` -> `"50s"`, `3` -> error, `51` -> error.
- `decode_inline_rows`: round-trip all scalar types, `None` nulls, base64 `BINARY`, `STRUCT` JSON, mismatched row width error, invalid `INT` error.
- `parse_parameters_json` and `rewrite_positional_params_for_rest`: positional `?` rewritten to `:vtb_p<n>` while skipping `'?'`, `` `?` ``, `-- ?`, and `/* ? */`; named `:name` preserved; typed `NULL` omits `value`; arity mismatch and malformed JSON return errors.
- `StatementResponse` serde deserialization for `PENDING`, `SUCCEEDED` (`EXTERNAL_LINKS` with `http_headers` and `next_chunk_index`), and `FAILED` (`error_code`, `sql_state`).

## Verification

Run the crate library unit tests covering `codec`.

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib codec --quiet
```

## Acceptance Criteria

- All REST v2.0 payload types, path routing rules, `wait_timeout` bounds, and inline row decoders live in `src/codec.rs`.
- `MAX_INLINE_BYTES` equals `26_214_400`.
- All `codec` unit tests pass.

## Notes & Discoveries

- Keeping `DECIMAL`, `DATE`, and `TIMESTAMP` inline strings avoids precision loss before Python adapter hydration or Arrow IPC conversion.

[^bigquery-codec]: `src/rs/vertebra-bigquery/src/codec.rs` — Reference codec layout.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Engine requirements.
