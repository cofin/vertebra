---
type: Task
id: "ch01-databricks:t13"
chapter_id: ch01-databricks
title: "Implement TCLIService types and request encoders"
description: "Add HiveServer2 handle and status types plus request encoders, including TSparkGetDirectResults, TSparkArrowTypes, and TSparkParameter."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t12"
read_set:
  - "src/rs/vertebra-databricks/src/thrift_proto.rs:1-120"
  - "src/rs/vertebra-databricks/src/codec.rs:1-90"
files:
  - src/rs/vertebra-databricks/src/thrift_types.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/src/thrift_types.rs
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
    title: "TCLIService field ids including Databricks 128x extensions"
  - id: chapter-spec
    resource: .agents/bundles/specs/native-drivers-expansion/chapters/ch01-databricks/spec.md
    title: "Thrift contract notes"
tags:
  - databricks
  - thrift
  - protocol
  - rust
---

# Implement TCLIService types and request encoders

## Objective & Scope Boundary

Add `src/thrift_types.rs` with `TCLIService` handle and status types and every request encoder the client sends (`REQ-12`) [^tcliservice-idl] [^chapter-spec].

Add `pub mod thrift_types;` to `src/lib.rs`. Response decoders belong to `t14`.

Field ids come from `TCLIService.thrift` as shipped in `databricks-sql-python` [^tcliservice-idl]. Loopback tests in `t14`..`t16` check encoder and decoder symmetry; the opt-in live cluster test in `t34` checks them against a server.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/thrift_proto.rs:1-120` — `BinaryWriter`, `BinaryReader`, `TType`.
- `src/rs/vertebra-databricks/src/codec.rs:1-90` — `DatabricksParameter`.

## Symbol & Signature Contracts

- `pub const SPARK_CLI_SERVICE_PROTOCOL_V7: i64 = 42_247;` (`0xA507`) [^chapter-spec].
- `THandleIdentifier { guid: Vec<u8> /* 1 */, secret: Vec<u8> /* 2 */ }`; `TSessionHandle { session_id /* 1 */ }`; `TOperationHandle { operation_id /* 1 */, operation_type: i32 /* 2 */, has_result_set: bool /* 3 */, modified_row_count: Option<f64> /* 4 */ }`. Each has `write` and `read`.
- `TStatus { status_code: i32 /* 1 */, info_messages /* 2 */, sql_state /* 3 */, error_code: Option<i32> /* 4 */, error_message /* 5 */ }` with `read` and `check()`.
- `TSparkGetDirectResults { max_rows: i64 /* 1 */, max_bytes: Option<i64> /* 2 */ }`.
- `TSparkArrowTypes { timestamp_as_arrow /* 1 */, decimal_as_arrow /* 2 */, complex_types_as_arrow /* 3 */, interval_types_as_arrow /* 4 */ }`, all `Option<bool>`.
- `TSparkParameterValue { string_value: Option<String> /* 1 */, double_value: Option<f64> /* 2 */, boolean_value: Option<bool> /* 3 */ }`.
- `TSparkParameter { ordinal: Option<i32> /* 1 */, name: Option<String> /* 2 */, param_type: Option<String> /* 3 */, value: Option<TSparkParameterValue> /* 4 */ }`.
- `pub fn spark_parameters(params: &[DatabricksParameter]) -> Vec<TSparkParameter>`: named entries set `name`; positional entries set `ordinal` (1-based); non-null values use `string_value`; `NULL` omits `value` and sends type `VOID`.
- Encoders return a full message (`Call`) as `Vec<u8>`:
  - `encode_open_session_req(seq, catalog, schema)`: `client_protocol_i64` (`1282`) `= SPARK_CLI_SERVICE_PROTOCOL_V7`, field `1` omitted, optional `initialNamespace` (`1284`, `TNamespace { 1 catalogName, 2 schemaName }`), `canUseMultipleCatalogs` (`1285`) `= true`.
  - `encode_close_session_req(seq, session)`.
  - `encode_execute_statement_req(seq, session, sql, query_timeout_secs, direct: TSparkGetDirectResults, params: &[TSparkParameter])`: `1` sessionHandle, `2` statement, `3` confOverlay, `4` runAsync `= true`, `5` queryTimeout, `1281` getDirectResults, `1282` canReadArrowResult `= true`, `1283` canDownloadResult `= true`, `1284` canDecompressLZ4Result `= true`, `1286` useArrowNativeTypes (`TSparkArrowTypes` with all four `true`), and `1288` parameters when non-empty.
  - `encode_get_operation_status_req`, `encode_get_result_set_metadata_req`, `encode_cancel_operation_req`, `encode_close_operation_req` (each `1` operationHandle).
  - `encode_fetch_results_req(seq, op, max_rows)`: `1` operationHandle, `2` orientation `= 0` (`FETCH_NEXT`), `3` maxRows.

## Edge Cases & Error Semantics

- `TStatus::check`: `0` and `1` succeed; `2` (`STILL_EXECUTING`) succeeds; `3` and `4` return `Thrift` with `sql_state` and `error_code`.
- `TStatus::check` on `4` (`INVALID_HANDLE`) marks the error so `t15` can drop the cached session.
- Unknown fields inside `read` methods go through `skip_value`.

## Public-Seam Test Blueprint

Each struct gets a loopback test: encode with `write`, read back with `read`, compare.

- `TSparkGetDirectResults`, `TSparkArrowTypes`, `TSparkParameter` (named, positional, `NULL`), `TOperationHandle`, `TStatus`.
- `encode_open_session_req` writes `1282` as `I64` `42247` and no field `1`.
- `encode_execute_statement_req` writes fields `1281`, `1286`, and `1288` with the expected nested values, and omits `1288` with no parameters.
- `TStatus::check` for codes `0`..`4`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib thrift_types:: --quiet
```

## Acceptance Criteria

- Every request struct round-trips through `BinaryWriter` and `BinaryReader`.
- `thrift_types::` tests pass.

## Notes & Discoveries

None yet.

[^tcliservice-idl]: https://github.com/databricks/databricks-sql-python/blob/main/src/databricks/sql/thrift_api/TCLIService/ttypes.py — Generated `TCLIService` types.
[^chapter-spec]: `.agents/bundles/specs/native-drivers-expansion/chapters/ch01-databricks/spec.md` — Thrift contract notes.
