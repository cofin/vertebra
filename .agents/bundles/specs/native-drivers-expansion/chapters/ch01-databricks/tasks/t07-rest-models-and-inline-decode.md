---
type: Task
id: "ch01-databricks:t07"
chapter_id: ch01-databricks
title: "Implement REST v2.0 models and inline decoding"
description: "Add Statement Execution REST v2.0 serde structs, wait_timeout validation, inline JSON_ARRAY cell decoding, and DML row-count extraction."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t06"
read_set:
  - "src/rs/vertebra-databricks/src/codec.rs:1-120"
  - "src/rs/vertebra-databricks/src/lib.rs:1-30"
files:
  - src/rs/vertebra-databricks/src/rest_models.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/src/rest_models.rs
estimated_loc: 270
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
    title: "Statement Execution API request and response shapes"
  - id: chapter-spec
    resource: .agents/bundles/specs/native-drivers-expansion/chapters/ch01-databricks/spec.md
    title: "REST contract notes"
tags:
  - databricks
  - rest
  - codec
  - rust
---

# Implement REST v2.0 models and inline decoding

## Objective & Scope Boundary

Add `src/rest_models.rs` with Statement Execution REST v2.0 serde structs, `wait_timeout` validation, and inline `JSON_ARRAY` decoding (`REQ-10`, `REQ-11`) [^statement-api] [^chapter-spec].

Add `pub mod rest_models;` to `src/lib.rs`. No network I/O.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/codec.rs:1-120` — `DatabricksColumnSchema`, `DatabricksCellValue`, `DatabricksParameter`.
- `src/rs/vertebra-databricks/src/lib.rs:1-30` — Module declarations.

## Symbol & Signature Contracts

- Constants: `MAX_INLINE_BYTES: u64 = 26_214_400` (`25 MiB`), `DEFAULT_WAIT_TIMEOUT_SECS: u64 = 30`, `MIN_NONZERO_WAIT_TIMEOUT_SECS: u64 = 5`, `MAX_WAIT_TIMEOUT_SECS: u64 = 50`.
- The API default `wait_timeout` is `10s` [^statement-api]; `DEFAULT_WAIT_TIMEOUT_SECS = 30` is a client choice [^chapter-spec].
- `StatementRequest { statement, warehouse_id, catalog, schema, parameters, disposition, format, wait_timeout, on_wait_timeout, byte_limit, row_limit, result_compression: Option<String> }`; `None` fields are skipped.
- `result_compression` is undocumented in the public API reference and comes from the `databricks-sql-python` SEA backend.
- `StatementResponse { statement_id, status, manifest: Option<StatementManifest>, result: Option<StatementResultData> }`.
- `StatementStatus { state: StatementState, error: Option<StatementServiceError> }`; `StatementState` is `Pending`, `Running`, `Succeeded`, `Failed`, `Canceled`, `Closed`.
- `StatementServiceError { error_code: Option<String>, message: Option<String>, sql_state: Option<String> }`.
- `StatementManifest { format, schema: StatementSchema, total_row_count, total_byte_count, total_chunk_count, truncated, result_compression: Option<String> }`.
- `StatementResultData { chunk_index, row_count, data_array: Option<Vec<Vec<Option<String>>>>, external_links: Option<Vec<ExternalLinkChunk>>, next_chunk_index, next_chunk_internal_link }`.
- `ExternalLinkChunk { external_link: String, expiration: Option<String>, chunk_index: u64, row_count: Option<u64>, byte_count: Option<u64>, http_headers: Option<HashMap<String, String>>, next_chunk_index: Option<u64>, next_chunk_internal_link: Option<String> }`. `http_headers` is optional.
- `pub fn manifest_compression(manifest: Option<&StatementManifest>) -> &str` returns `"NONE"` when the field is absent.
- `pub fn schema_from_manifest(manifest: &StatementManifest) -> Vec<DatabricksColumnSchema>`.
- `pub fn format_wait_timeout(secs: u64) -> Result<String, DatabricksError>` accepts `0` and `5..=50`.
- `pub fn decode_inline_rows(schema: &[DatabricksColumnSchema], data_array: &[Vec<Option<String>>]) -> Result<Vec<Vec<DatabricksCellValue>>, DatabricksError>`.
- `pub fn extract_dml_rowcount(schema: &[DatabricksColumnSchema], rows: &[Vec<DatabricksCellValue>]) -> Option<i64>` reads `num_affected_rows` or `num_inserted_rows`.

## Edge Cases & Error Semantics

- `format_wait_timeout` rejects `1..=4` and `> 50` with `InvalidArgument`.
- `decode_inline_rows`: `BOOLEAN` to `Bool`; `BYTE`/`SHORT`/`INT`/`LONG` to `Int64`; `FLOAT`/`DOUBLE` to `Float64`; `BINARY` base64 to `Bytes`; `ARRAY`/`MAP`/`STRUCT` to `Json`; other types to `String`; `None` to `Null`.
- `DECIMAL`, `DATE`, and `TIMESTAMP` stay strings to avoid precision loss.
- Row width mismatch and unparsable `BOOLEAN` or integer text return `Codec`.

## Public-Seam Test Blueprint

- `format_wait_timeout`: `0`, `5`, `50` succeed; `3` and `51` fail.
- `StatementResponse` deserializes `PENDING`, `SUCCEEDED` with `EXTERNAL_LINKS` with and without `http_headers`, and `FAILED` with `error_code` and `sql_state`.
- `manifest_compression` returns `"LZ4_FRAME"` when set and `"NONE"` when absent.
- `decode_inline_rows` covers every scalar group, nulls, base64 `BINARY`, `STRUCT` JSON, width mismatch, and bad `INT`.
- `StatementRequest` serialization omits `result_compression` when `None`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib rest_models:: --quiet
```

## Acceptance Criteria

- `MAX_INLINE_BYTES == 26_214_400`.
- REST payload types round-trip the documented shapes.
- `rest_models::` tests pass.

## Notes & Discoveries

None yet.

[^statement-api]: https://docs.databricks.com/api/workspace/statementexecution — Statement Execution API reference.
[^chapter-spec]: `.agents/bundles/specs/native-drivers-expansion/chapters/ch01-databricks/spec.md` — REST contract notes.
