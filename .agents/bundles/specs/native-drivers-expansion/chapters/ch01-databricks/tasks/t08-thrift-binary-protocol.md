---
type: Task
id: "ch01-databricks:t08"
chapter_id: ch01-databricks
title: "Implement Thrift TBinaryProtocol primitives and TCLIService types"
description: "Add clean-room Thrift TBinaryProtocol encoder/decoder and HiveServer2 TCLIService RPC request/response structs with bounded frame validation."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t07"
read_set:
  - "src/rs/vertebra-databricks/src/errors.rs:1-80"
  - "src/rs/vertebra-databricks/src/codec.rs:45-120"
  - "src/rs/vertebra-databricks/src/lib.rs:1-30"
files:
  - src/rs/vertebra-databricks/src/thrift_proto.rs
  - src/rs/vertebra-databricks/src/thrift_types.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/src/thrift_proto.rs
  - src/rs/vertebra-databricks/src/thrift_types.rs
estimated_loc: 245
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Requirement REQ-12 HiveServer2 Thrift over HTTP"
tags:
  - databricks
  - thrift
  - protocol
  - rust
---

# Implement Thrift TBinaryProtocol primitives and TCLIService types

## Objective & Scope Boundary

Implement clean-room Thrift `TBinaryProtocol` wire encoding/decoding (`src/thrift_proto.rs`) and the HiveServer2 `TCLIService` RPC struct subset (`src/thrift_types.rs`) without pulling external Thrift crate dependencies (`REQ-12`).

Add `pub mod thrift_proto;` and `pub mod thrift_types;` to `src/rs/vertebra-databricks/src/lib.rs`. Do not add HTTP transport calls here.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/errors.rs:1-80` — `DatabricksError::Thrift` and `DatabricksError::Codec`.
- `src/rs/vertebra-databricks/src/codec.rs:45-120` — `DatabricksColumnSchema` and `DatabricksCellValue`.
- `src/rs/vertebra-databricks/src/lib.rs:1-30` — Module registration declarations.

## Symbol & Signature Contracts

### `src/rs/vertebra-databricks/src/thrift_proto.rs`

- Constants:
  - `pub const VERSION_1: u32 = 0x8001_0000;`
  - `pub const MAX_THRIFT_DEPTH: usize = 64;`
  - `pub const MAX_THRIFT_FRAME_BYTES: usize = 256 * 1024 * 1024;`
  - Wire type enum `TType`: `Stop = 0`, `Bool = 2`, `Byte = 3`, `Double = 4`, `I16 = 6`, `I32 = 8`. Also `I64 = 10`, `String = 11`, `Struct = 12`, `Map = 13`, `Set = 14`, `List = 15`.
  - Message type enum `TMessageType`: `Call = 1`, `Reply = 2`, `Exception = 3`.
- `pub struct BinaryWriter` wrapping `Vec<u8>`:
  - `write_message_begin(name: &str, msg_type: TMessageType, seq_id: i32)`
  - `write_field_begin(field_type: TType, field_id: i16)`, `write_field_stop()`
  - `write_bool`, `write_byte`, `write_i16`, `write_i32`, `write_i64`, `write_double`, `write_bytes`, `write_string`
  - `write_list_begin(elem_type: TType, len: usize)`, `write_map_begin(k: TType, v: TType, len: usize)`
  - `into_bytes(self) -> Vec<u8>`
- `pub struct BinaryReader<'a>`:
  - `read_message_begin(&mut self) -> Result<(String, TMessageType, i32), DatabricksError>`
  - `read_field_begin(&mut self) -> Result<Option<(TType, i16)>, DatabricksError>` (`None` on `Stop`).
  - Matching primitive readers plus `read_list_begin`, `read_map_begin`, and `skip_value(&mut self, field_type: TType, depth: usize)`.
  - `read_application_exception(&mut self) -> Result<String, DatabricksError>` for `TMessageType::Exception`.

### `src/rs/vertebra-databricks/src/thrift_types.rs`

- `pub const SPARK_CLI_SERVICE_PROTOCOL_V7: i64 = 42_247;` (`0x0000_A507`, sent on `TOpenSessionReq` field `1282` `client_protocol_i64` as `TType::I64`, omitting field `1` `client_protocol`).
- Handle types: `THandleIdentifier { guid: Vec<u8>, secret: Vec<u8> }`, `TSessionHandle`, and `TOperationHandle { id, operation_type: i32, has_result_set: bool }`.
- Status type: `TStatus { status_code: i32, sql_state: Option<String>, error_code: Option<i32>, error_message: Option<String> }` with `check(&self) -> Result<(), DatabricksError>` (`0` success, `1` info, `2` still executing, `3` error, `4` invalid handle).
- Request encoders:
  - `encode_open_session_req(seq_id: i32, catalog: Option<&str>, schema: Option<&str>) -> Vec<u8>` (writes field `1282` `client_protocol_i64 = SPARK_CLI_SERVICE_PROTOCOL_V7`, optional field `1284` `initialNamespace`, and field `1285` `canUseMultipleCatalogs = true`).
  - `encode_close_session_req(seq_id: i32, session: &TSessionHandle) -> Vec<u8>`
  - `encode_execute_statement_req(seq_id: i32, session: &TSessionHandle, sql: &str, run_async: bool, query_timeout_secs: i64, parameters: &[DatabricksParameter]) -> Vec<u8>` (sets `confOverlay` field `3` with `spark.thriftserver.arrowBasedRowSet.timestampAsString = "false"`, field `1281` `getDirectResults`, `1282` `canReadArrowResult`, `1283` `canDownloadResult`, `1284` `canDecompressLZ4Result`, `1286` `useArrowNativeTypes`, and optional field `1288` `list<TSparkParameter>`).
  - `encode_get_operation_status_req(seq_id: i32, op: &TOperationHandle) -> Vec<u8>`
  - `encode_get_result_set_metadata_req(seq_id: i32, op: &TOperationHandle) -> Vec<u8>`
  - `encode_fetch_results_req(seq_id: i32, op: &TOperationHandle, max_rows: i64) -> Vec<u8>` (`orientation = 0` `FETCH_NEXT`).
  - `encode_cancel_operation_req(seq_id: i32, op: &TOperationHandle) -> Vec<u8>`
  - `encode_close_operation_req(seq_id: i32, op: &TOperationHandle) -> Vec<u8>`
- Response decoders:
  - `decode_open_session_resp`, `decode_status_only_resp`, `decode_execute_statement_resp`, `decode_operation_status_resp`, `decode_result_set_metadata_resp` (returns `Vec<DatabricksColumnSchema>`, optional Arrow `schema_bytes`, `lz4_compressed: bool`), and `decode_fetch_results_resp` (returns `has_more_rows: bool`, `TRowSetData::ArrowBatches(Vec<Vec<u8>>)`, `TRowSetData::ResultLinks(Vec<ThriftArrowResultLink>)` for `TSparkArrowResultLink` Cloud Fetch, or `TRowSetData::Columns(Vec<TColumnData>)`).
- Columnar decoder `pub fn tcolumns_to_rows(columns: &[TColumnData]) -> Result<Vec<Vec<DatabricksCellValue>>, DatabricksError>` supporting HiveServer2 null bitsets (`nulls[row / 8] & (1 << (row % 8))`).

## Edge Cases & Error Semantics

- Reject negative list/map/string lengths or lengths exceeding remaining input buffer or `MAX_THRIFT_FRAME_BYTES` before allocating `Vec`.
- Reject nested structs/lists/maps exceeding `MAX_THRIFT_DEPTH` (`64`) with `DatabricksError::Codec`.
- Ignore unknown optional fields in server replies via `skip_value` so newer Databricks server versions never break decoding.
- On `TMessageType::Exception`, parse the `TApplicationException` message and return `DatabricksError::Thrift`.
- On `TOperationState`: map `0 | 1 | 7` -> `Running`, `2` -> `Finished`, `3` -> `Canceled`, `4` -> `Closed`, `5` -> `Error`, `6` -> `Unknown`, and `8` -> `TimedOut`.

## Public-Seam Test Blueprint

- Unit tests in `src/thrift_proto.rs`:
  - Strict version header round-trip, all primitive types, lists, maps, nested structs, and `skip_value` over unknown fields.
  - Truncated input, negative string length, oversized length (`> MAX_THRIFT_FRAME_BYTES`), and depth `> 64` return `DatabricksError::Codec`.
- Unit tests in `src/thrift_types.rs`:
  - Encode/decode round-trip for `OpenSession`, `ExecuteStatement`, `GetOperationStatus`, `GetResultSetMetadata`, `FetchResults` (`TSparkArrowBatch` and columnar `TColumn` with null bitset).
  - `TStatus::check` succeeds for `0`/`1` and returns `DatabricksError::Thrift` preserving `sql_state` and `error_code` for `3`/`4`.

## Verification

Run the Thrift protocol and type codec unit tests.

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib thrift_ --quiet
```

## Acceptance Criteria

- Zero external Thrift crates added to `Cargo.toml`.
- All 8 `TCLIService` request/response pairs round-trip cleanly and ignore unknown fields.
- Malformed lengths and deep nesting fail with `DatabricksError::Codec` without panicking or over-allocating.

## Notes & Discoveries

- HiveServer2 `TColumn` null bitsets store bits LSB-first within each byte (`bit_index = row_index % 8`).

[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Requirement REQ-12.
