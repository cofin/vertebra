---
type: Task
id: "ch01-databricks:t14"
chapter_id: ch01-databricks
title: "Implement TCLIService response decoders"
description: "Add HiveServer2 response decoders, including the TSparkDirectResults branch, result set metadata, Arrow batches, result links, and columnar TColumn rows."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t13"
read_set:
  - "src/rs/vertebra-databricks/src/thrift_types.rs:1-140"
  - "src/rs/vertebra-databricks/src/thrift_proto.rs:1-120"
  - "src/rs/vertebra-databricks/src/codec.rs:1-90"
files:
  - src/rs/vertebra-databricks/src/thrift_decode.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/src/thrift_decode.rs
estimated_loc: 300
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
    title: "TCLIService response field ids"
tags:
  - databricks
  - thrift
  - protocol
  - rust
---

# Implement TCLIService response decoders

## Objective & Scope Boundary

Add `src/thrift_decode.rs` with decoders for every response the client reads (`REQ-12`) [^tcliservice-idl].

Add `pub mod thrift_decode;` to `src/lib.rs`. Field ids come from `TCLIService.thrift` in `databricks-sql-python` [^tcliservice-idl]; loopback tests here and the opt-in live test check them.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/thrift_types.rs:1-140` — Handles, `TStatus`, request structs.
- `src/rs/vertebra-databricks/src/thrift_proto.rs:1-120` — `BinaryReader`, `skip_value`.
- `src/rs/vertebra-databricks/src/codec.rs:1-90` — `DatabricksColumnSchema`, `DatabricksCellValue`.

## Symbol & Signature Contracts

- `OpenSessionResp { status /* 1 */, session: Option<TSessionHandle> /* 3 */ }`.
- `OperationStatus { status /* 1 */, state: Option<TOperationState> /* 2 */, sql_state /* 3 */, error_code /* 4 */, error_message /* 5 */ }`; `TOperationState` maps `0`/`1`/`7` to `Running`, `2` `Finished`, `3` `Canceled`, `4` `Closed`, `5` `Error`, `6` `Unknown`, `8` `TimedOut`.
- `ResultSetMetadata { status /* 1 */, schema: Vec<DatabricksColumnSchema> /* 2 TTableSchema */, result_format: Option<i32> /* 1281 */, lz4_compressed: bool /* 1282 */, arrow_schema: Option<Vec<u8>> /* 1283 */ }`.
- `FetchResultsPage { status /* 1 */, has_more_rows: bool /* 2 */, rows: TRowSetData /* 3 TRowSet */ }`.
- `TRowSetData` is `Columns(Vec<TColumnData>)` (TRowSet `3`), `ArrowBatches(Vec<ArrowBatch>)` (TRowSet `1281`, `TSparkArrowBatch { 1 batch, 2 rowCount }`), `ResultLinks(Vec<ThriftResultLink>)` (TRowSet `1282`, `TSparkArrowResultLink { 1 fileLink, 2 expiryTime, 3 startRowOffset, 4 rowCount, 5 bytesNum, 6 httpHeaders }`), or `Empty`.
- `DirectResults { operation_status: Option<OperationStatus> /* 1 */, result_set_metadata: Option<ResultSetMetadata> /* 2 */, result_set: Option<FetchResultsPage> /* 3 */, close_operation: Option<TStatus> /* 4 */ }`.
- `ExecuteStatementResp { status /* 1 */, operation: Option<TOperationHandle> /* 2 */, direct_results: Option<DirectResults> /* 1281 */ }`.
- Decoders: `decode_open_session_resp`, `decode_status_only_resp`, `decode_execute_statement_resp`, `decode_operation_status_resp`, `decode_result_set_metadata_resp`, `decode_fetch_results_resp`. Each reads the message header, handles `Exception`, and reads field `0` (`success`).
- `pub fn tcolumns_to_rows(columns: &[TColumnData]) -> Result<Vec<Vec<DatabricksCellValue>>, DatabricksError>` honors null bitsets (`nulls[row / 8] & (1 << (row % 8))`).

## Edge Cases & Error Semantics

- `decode_execute_statement_resp` reads `directResults` when present and leaves it `None` otherwise.
- Unknown fields are skipped at every level.
- `TColumn` variants of unequal length return `Codec`.
- `TTableSchema` columns map `TTypeId` to Databricks `type_name` (`BOOLEAN_TYPE` to `BOOLEAN`, and so on); unknown ids become `STRING`.

## Public-Seam Test Blueprint

Each test encodes a reply with `BinaryWriter` and decodes it:

- `ExecuteStatementResp` with no `directResults`, and with all four `directResults` members.
- `DirectResults` with a `Running` status and no result set.
- `ResultSetMetadata` with `arrowSchema` and `lz4Compressed = true`.
- `FetchResultsPage` for each `TRowSetData` variant, including `httpHeaders` on a result link.
- `tcolumns_to_rows` with nulls in string and i64 columns, and a length mismatch.
- An `Exception` reply returns `Thrift`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib thrift_decode:: --quiet
```

## Acceptance Criteria

- Every response struct decodes from its encoded form, including `directResults`.
- `thrift_decode::` tests pass.

## Notes & Discoveries

- HiveServer2 null bitsets are LSB-first within each byte.

[^tcliservice-idl]: https://github.com/databricks/databricks-sql-python/blob/main/src/databricks/sql/thrift_api/TCLIService/ttypes.py — Generated `TCLIService` types.
