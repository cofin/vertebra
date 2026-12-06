---
type: Task
id: "ch01-databricks:t06"
chapter_id: ch01-databricks
title: "Implement shared codec types, path router, and parameters"
description: "Add shared Databricks value and option types, HTTP path routing between warehouse and cluster targets, parameter JSON parsing, and the REST positional parameter rewriter."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t05"
read_set:
  - "src/rs/vertebra-bigquery/src/codec.rs:1-120"
  - "src/rs/vertebra-databricks/src/errors.rs:1-60"
  - "src/rs/vertebra-databricks/src/lib.rs:1-30"
files:
  - src/rs/vertebra-databricks/src/codec.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/src/codec.rs
estimated_loc: 280
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bigquery-codec
    resource: src/rs/vertebra-bigquery/src/codec.rs
    title: "Reference cell value and parameter JSON codec"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Requirements REQ-10 and REQ-12"
tags:
  - databricks
  - codec
  - rust
---

# Implement shared codec types, path router, and parameters

## Objective & Scope Boundary

Add `src/codec.rs` with the value, schema, option, and result types shared by REST and Thrift, plus HTTP path routing and parameter handling (`REQ-10`, `REQ-12`) [^root-spec] [^bigquery-codec].

Add `pub mod codec;` to `src/lib.rs`. REST serde structs belong to `t07`.

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/src/codec.rs:1-120` — Cell value and parameter JSON conventions [^bigquery-codec].
- `src/rs/vertebra-databricks/src/errors.rs:1-60` — `DatabricksError` variants.
- `src/rs/vertebra-databricks/src/lib.rs:1-30` — Module declarations.

## Symbol & Signature Contracts

- `#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)] pub enum ProtocolMode { #[default] Auto, Rest, Thrift }` with `parse(&str)`.
- `#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)] pub enum ResultDisposition { #[default] ExternalLinks, Inline }` with `parse(&str)` and `as_api_str()` (`"EXTERNAL_LINKS"`, `"INLINE"`).
- `#[derive(Clone, Debug, PartialEq, Eq)] pub enum HttpPathTarget { Warehouse { warehouse_id, http_path }, Cluster { org_id, cluster_id, http_path }, CustomThrift { http_path } }`.
- `pub fn parse_http_path(http_path: &str, explicit_warehouse_id: Option<&str>, protocol: ProtocolMode) -> Result<HttpPathTarget, DatabricksError>`.
- `#[derive(Clone, Debug, PartialEq)] pub enum DatabricksCellValue { Null, Bool(bool), Int64(i64), Float64(f64), String(String), Bytes(Vec<u8>), Json(String) }`.
- `#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)] pub struct DatabricksColumnSchema { name, type_name, type_text, position: usize, type_precision: Option<i64>, type_scale: Option<i64>, nullable: bool }`.
- `#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)] pub struct DatabricksParameter { name: Option<String>, value: Option<String>, #[serde(rename = "type")] param_type: Option<String> }` (`None` fields skipped on serialize).
- `#[derive(Clone, Debug, Default)] pub struct DatabricksQueryOptions { catalog, schema, wait_timeout_secs: Option<u64>, query_timeout_ms: Option<u64>, disposition: Option<ResultDisposition>, byte_limit: Option<u64>, row_limit: Option<u64>, parameters: Vec<DatabricksParameter> }`.
- `#[derive(Clone, Debug, Default)] pub struct DatabricksQueryResult { columns: Vec<String>, schema: Vec<DatabricksColumnSchema>, rows: Vec<Vec<DatabricksCellValue>>, total_rows: u64, total_byte_count: Option<u64>, truncated: bool, statement_id: Option<String>, num_dml_affected_rows: Option<i64>, disposition: String, format: String, compression: Option<String> }`.
- `pub fn parse_parameters_json(raw: &str) -> Result<Vec<DatabricksParameter>, DatabricksError>`.
- `pub fn rewrite_positional_params_for_rest(sql: &str, params: &[DatabricksParameter]) -> Result<(String, Vec<DatabricksParameter>), DatabricksError>` rewrites `?` outside string literals, quoted identifiers, `--` comments, and `/* */` comments to `:vtb_p0`, `:vtb_p1`, ... and names the matching parameters. REST v2.0 accepts named parameters only.

## Edge Cases & Error Semantics

- `parse_http_path` trims whitespace, adds a missing leading `/`, and strips a trailing `/`.
- Warehouse paths: `/sql/1.0/endpoints/<id>` and `/sql/1.0/warehouses/<id>`, where `<id>` is non-empty `[A-Za-z0-9_-]+` with no extra segments.
- Cluster path: `/sql/protocolv1/o/<org_id>/<cluster_id>` with both segments non-empty.
- `Rest` on a cluster path without `explicit_warehouse_id` returns `InvalidArgument`; with it, the target is `Warehouse`.
- `explicit_warehouse_id` with an empty path yields `/sql/1.0/warehouses/<id>`.
- Unknown paths are `CustomThrift` under `Thrift` or `Auto`, and `InvalidArgument` under `Rest`.
- The rewriter rejects mixing named and positional parameters and arity mismatches with `InvalidArgument`.
- Malformed parameter JSON returns `InvalidArgument`.

## Public-Seam Test Blueprint

- Paths: `/sql/1.0/endpoints/abc123`, `/sql/1.0/warehouses/wh-9`, `sql/protocolv1/o/12345/0102-abc`, cluster plus `Rest` (error), cluster plus explicit warehouse id, `/sql/2.0/custom` under `Thrift` and `Rest`.
- Rewriter: `?` becomes `:vtb_p<n>` while `'?'`, `` `?` ``, `-- ?`, and `/* ? */` stay; named `:name` passes through; arity mismatch errors.
- `parse_parameters_json`: typed `NULL` omits `value`; malformed JSON errors.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib codec:: --quiet
```

## Acceptance Criteria

- Shared types, path routing, and parameter handling live in `src/codec.rs`.
- `codec::` tests pass.

## Notes & Discoveries

None yet.

[^bigquery-codec]: `src/rs/vertebra-bigquery/src/codec.rs` — Reference codec layout.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Engine requirements.
