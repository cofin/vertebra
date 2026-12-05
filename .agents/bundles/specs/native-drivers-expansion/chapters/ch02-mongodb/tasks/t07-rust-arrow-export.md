---
type: Task
id: "ch02-mongodb:t07"
chapter_id: ch02-mongodb
title: "Implement BSON-to-Arrow IPC ShmRegion exporter preserving explicit zero-row schemas"
description: "Create src/rs/vertebra-mongodb/src/arrow_export.rs exporting typed or raw BSON documents into unregistered VTBARROW shared-memory regions."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t06"
read_set:
  - "src/rs/vertebra-mssql/src/arrow_export.rs:1-60"
  - "src/rs/vertebra-mssql/src/arrow_export.rs:250-297"
  - "src/rs/vertebra-db/src/py_broker.rs:13-24"
files:
  - src/rs/vertebra-mongodb/src/arrow_export.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/arrow_export.rs
estimated_loc: 230
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
sources:
  - id: mssql-arrow
    resource: src/rs/vertebra-mssql/src/arrow_export.rs
    title: "VTBARROW ShmRegion IPC StreamWriter handoff pattern"
  - id: db-py-broker
    resource: src/rs/vertebra-db/src/py_broker.rs
    title: "next_shm_name helper respecting macOS 31-byte limit"
  - id: db-arrow-shm
    resource: src/rs/vertebra-db/src/arrow_shm.rs
    title: "write_shm_arrow_region_unregistered and read_shm_arrow_frame helpers"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-22 Arrow IPC export and zero-row schema invariant"
tags:
  - rust
  - mongodb
  - arrow
  - shm
---

# t07 — Implement BSON-to-Arrow IPC `ShmRegion` exporter preserving explicit zero-row schemas

## Objective & Scope Boundary

Implement BSON document export to Arrow IPC `VTBARROW` shared memory in `src/rs/vertebra-mongodb/src/arrow_export.rs` and declare `pub mod arrow_export;` in `lib.rs` [^mssql-arrow] [^root-spec]. Support explicit `(field_path, type_name)` schemas, projection-based column selection, dotted nested field lookup, Extended JSON encoding for nested objects/arrays, and zero-row empty `RecordBatch` output preserving every declared `Field`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/arrow_export.rs:1-60` — Arrow array imports, `ShmArrowBatchPart`, and `next_shm_name` prefix helper.
- `src/rs/vertebra-mssql/src/arrow_export.rs:250-297` — `StreamWriter` IPC finalization and `write_shm_arrow_region_unregistered`.
- `src/rs/vertebra-db/src/py_broker.rs:13-24` — `next_shm_name` generating `/vtb-mg-<hexpid>-<hexseq>` within macOS `PSHMNAMLEN`.

## Symbol & Signature Contracts

Define in `src/rs/vertebra-mongodb/src/arrow_export.rs`:

```rust
pub type ShmArrowBatchPart = (String, usize, usize, std::sync::Arc<vertebra_core::shm::ShmRegion>);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ArrowColumnType {
    Utf8,
    Int32,
    Int64,
    Float64,
    Bool,
    Binary,
    TimestampUsUtc,
    Json,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArrowFieldSpec {
    pub path: String,
    pub column_name: String,
    pub data_type: ArrowColumnType,
    pub nullable: bool,
}
```

Required public functions:

- `pub fn next_mongodb_shm_name() -> String` (calls `next_shm_name("/vtb-mg", '-')`) [^db-py-broker].
- `pub fn parse_arrow_column_type(raw: &str) -> Result<ArrowColumnType, MongoError>` (accepts `"utf8"`/`"string"`, `"int32"`, `"int64"`, `"float64"`, `"bool"`/`"boolean"`, `"binary"`/`"bytes"`, `"timestamp_us_utc"`/`"timestamp"`/`"datetime"`, `"json"` case-insensitively).
- `pub fn parse_schema_specs(specs: &[(String, String)]) -> Result<Vec<ArrowFieldSpec>, MongoError>`
- `pub fn infer_schema_specs(docs: &[bson::Document], projection: Option<&bson::Document>) -> Vec<ArrowFieldSpec>`
- `pub fn lookup_dotted_field<'a>(doc: &'a bson::Document, path: &str) -> Option<&'a bson::Bson>`
- `pub fn documents_to_record_batch(docs: &[bson::Document], specs: &[ArrowFieldSpec]) -> Result<arrow_array::RecordBatch, MongoError>`
- `pub fn documents_to_shm_arrow(docs: &[bson::Document], specs: &[ArrowFieldSpec]) -> Result<ShmArrowBatchPart, MongoError>`
- `pub fn raw_documents_to_shm_arrow(raw_docs: &[Vec<u8>], specs: &[ArrowFieldSpec]) -> Result<ShmArrowBatchPart, MongoError>`

## Edge Cases & Error Semantics

- **Zero-row results with explicit schema:** `documents_to_record_batch(&[], specs)` returns a valid `RecordBatch::new_empty(schema)` so consumers inspect full column names and Arrow types even on empty collections [^root-spec].
- **Zero-row results with projection only:** `infer_schema_specs(&[], Some(proj))` creates nullable `Utf8` fields for every included key (`value == 1` or `true`), including `_id` unless explicitly excluded (`_id: 0` or `false`).
- **Zero-row results with neither schema nor projection:** returns a `ImproperConfigurationError` explaining that Arrow export over empty unprojected results requires an explicit `schema` or `projection`.
- **Type coercion & mixed values:**
  - `Utf8`: `String` directly; `ObjectId` -> 24-char hex; `Decimal128` -> decimal string; scalars -> `to_string()`; nested `Document`/`Array` -> Extended JSON string; `Null`/`Undefined`/missing -> Arrow null.
  - `Int32` / `Int64`: widens `Int32` to `Int64`; out-of-range `Int64` into `Int32` returns `DataError`.
  - `Float64`: converts `Double`, `Int32`, `Int64`; rejects non-numeric strings with `DataError`.
  - `TimestampUsUtc`: converts `bson::DateTime` milliseconds to microseconds via `checked_mul(1_000)` (`DataError` on overflow).
  - `Binary`: emits `Binary.bytes` or `ObjectId.bytes()` (12 bytes).
  - `Json`: serializes any `Bson` value as canonical Relaxed Extended JSON string (`serde_json::to_string(&bson.into_relaxed_extjson())`).
- Unknown type string in `parse_arrow_column_type` returns `ImproperConfigurationError`.
- On SHM allocation failure, propagate the error with segment name and OS detail without falling back to anonymous memory [^db-arrow-shm].
- Duplicate column names in explicit `schema_spec` return `ImproperConfigurationError`.

## Public-Seam Test Blueprint

Inline `#[cfg(test)] mod tests` in `src/rs/vertebra-mongodb/src/arrow_export.rs`:

1. `test_explicit_schema_all_column_types_and_ipc_roundtrip` — export documents covering all 8 `ArrowColumnType` variants to `VTBARROW` `ShmRegion`, decode back with `arrow_ipc::reader::StreamReader`, and verify exact column values and null bitmaps.
2. `test_dotted_nested_field_lookup` — verify `"meta.owner.id"` extracts nested scalars and missing intermediates yield Arrow nulls.
3. `test_zero_row_preserves_explicit_schema` — export `&[]` with 3 explicit fields, read IPC stream, and assert `num_rows() == 0` with identical field names and `DataType`s.
4. `test_infer_schema_from_projection_and_mixed_types` — verify projection inclusion/exclusion (`_id: 0`) and mixed `Int32`/`String` widening to `Utf8`.
5. `test_empty_unprojected_and_invalid_type_errors` — verify expected `ImproperConfigurationError` and `Int64` overflow into `Int32` `DataError`.
6. `test_raw_documents_to_shm_arrow` — encode `bson::Document` bytes and verify identical IPC output.

## Verification

```bash
# Run Arrow IPC and ShmRegion export unit tests
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb arrow_export::tests --quiet

# Check clippy with warnings denied
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets -- -D warnings
```

## Acceptance Criteria

- [ ] Explicit schemas support all 8 Arrow types plus dotted nested paths.
- [ ] Zero-row exports emit a valid Arrow IPC stream with exact column schema metadata.
- [ ] SHM segments use `/vtb-mg-` prefix and unregistered `ShmRegion` ownership.
- [ ] All `arrow_export::tests` and `cargo clippy` checks pass.

## Notes & Discoveries

Use `arrow_schema::DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))` for `TimestampUsUtc` to match `vertebra-mssql` and `vertebra-bigquery`.

[^mssql-arrow]: `src/rs/vertebra-mssql/src/arrow_export.rs` — `VTBARROW` `StreamWriter` and `ShmRegion` handoff pattern.
[^db-py-broker]: `src/rs/vertebra-db/src/py_broker.rs` — `next_shm_name` helper.
[^db-arrow-shm]: `src/rs/vertebra-db/src/arrow_shm.rs` — Unregistered shared-memory Arrow frame writer.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-22 Arrow export contract.
