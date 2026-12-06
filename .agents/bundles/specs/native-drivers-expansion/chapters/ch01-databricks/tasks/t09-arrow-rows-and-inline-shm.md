---
type: Task
id: "ch01-databricks:t09"
chapter_id: ch01-databricks
title: "Implement inline-to-SHM and Arrow-to-rows conversion"
description: "Convert inline or columnar Databricks rows into a typed Arrow SHM region and decode Arrow IPC streams into DatabricksCellValue rows."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t08"
read_set:
  - "src/rs/vertebra-databricks/src/arrow_ipc.rs:1-90"
  - "src/rs/vertebra-databricks/src/codec.rs:1-90"
  - "src/rs/vertebra-db/src/arrow_shm.rs:268-440"
files:
  - src/rs/vertebra-databricks/src/arrow_rows.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/src/arrow_rows.rs
estimated_loc: 260
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: db-arrow-shm
    resource: src/rs/vertebra-db/src/arrow_shm.rs
    title: "ShmArrowStreamWriter"
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "Shared-memory region ownership contract"
tags:
  - databricks
  - arrow
  - shm
  - rust
---

# Implement inline-to-SHM and Arrow-to-rows conversion

## Objective & Scope Boundary

Add `src/arrow_rows.rs` so inline REST rows and Thrift columnar rows reach `ArrowCursor`, and Arrow results reach Python row methods (`REQ-03`, `REQ-11`).

Add `pub mod arrow_rows;` to `src/lib.rs`.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/arrow_ipc.rs:1-90` — `arrow_schema_from_columns`, `next_databricks_shm_name`, `write_arrow_streams_to_shm`.
- `src/rs/vertebra-databricks/src/codec.rs:1-90` — `DatabricksColumnSchema`, `DatabricksCellValue`.
- `src/rs/vertebra-db/src/arrow_shm.rs:268-440` — `ShmArrowStreamWriter`.

## Contracts & Edge Cases

- `pub fn write_inline_result_to_shm(schema: &[DatabricksColumnSchema], rows: &[Vec<DatabricksCellValue>]) -> Result<(String, usize, usize, Arc<ShmRegion>), DatabricksError>` builds one `RecordBatch` typed by `arrow_schema_from_columns(schema)`.
- `String` cells for `DECIMAL`, `DATE`, and `TIMESTAMP` columns parse into the mapped Arrow type; parse failures return `Codec`.
- Empty `rows` writes `Schema` plus EOS and returns `row_count = 0`.
- `pub fn arrow_streams_to_rows(ipc_streams: &[Bytes]) -> Result<(Vec<DatabricksColumnSchema>, Vec<Vec<DatabricksCellValue>>), DatabricksError>` decodes `Boolean`, `Int8`..`Int64`, `UInt8`..`UInt64`, `Float32`, `Float64`, `Utf8`, `LargeUtf8`, `Binary`, `LargeBinary`, `Decimal128` (string), `Date32` (ISO string), `Timestamp` (ISO string), and `Null`.
- Nested Arrow types become `Json` text.
- Empty streams return an empty schema and no rows.

## Test Matrix

| Case | Expected Result |
| --- | --- |
| Inline booleans, ints, floats, strings, binary, nulls | Region readable by `StreamReader` with matching values |
| Inline `DECIMAL(10,2)` and `DATE` strings | `Decimal128` and `Date32` columns |
| Inline empty rows with 2 columns | `row_count == 0`, schema kept |
| `arrow_streams_to_rows` over two streams | Rows concatenated in order with nulls, `Decimal128`, `Date32`, `Timestamp` |
| Region drop | No leftover `/dev/shm/vtb-dbx-*` files |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib arrow_rows:: --quiet
```

## Acceptance Criteria

- Inline and columnar rows produce valid SHM regions, including zero-row results.
- Arrow streams decode into `DatabricksCellValue` rows.
- `arrow_rows::` tests pass.

[^db-arrow-shm]: `src/rs/vertebra-db/src/arrow_shm.rs` — Shared `VTBARROW` writer.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — SHM ownership rules.
