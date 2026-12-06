---
type: Task
id: "ch02-mongodb:t11"
chapter_id: ch02-mongodb
title: "Implement streaming BSON-to-Arrow IPC ShmRegion export preserving zero-row schemas"
description: "Create src/rs/vertebra-mongodb/src/arrow_export.rs streaming projected RawDocument fields directly into ShmArrowStreamWriter without full-document decode or redundant clones."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t10"
read_set:
  - "src/rs/vertebra-mssql/src/arrow_export.rs:250-297"
  - "src/rs/vertebra-db/src/arrow_shm.rs:105-137"
  - "src/rs/vertebra-db/src/arrow_shm.rs:266-457"
  - "src/rs/vertebra-db/src/py_broker.rs:13-24"
files:
  - src/rs/vertebra-mongodb/src/arrow_export.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/arrow_export.rs
estimated_loc: 280
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-06T03:45:00Z"
sources:
  - id: mssql-arrow
    resource: src/rs/vertebra-mssql/src/arrow_export.rs
    title: "VTBARROW ShmRegion IPC StreamWriter handoff pattern"
  - id: db-arrow-shm
    resource: src/rs/vertebra-db/src/arrow_shm.rs
    title: "ShmArrowStreamWriter and write_shm_arrow_region_unregistered"
  - id: db-py-broker
    resource: src/rs/vertebra-db/src/py_broker.rs
    title: "next_shm_name helper within the macOS name limit"
  - id: crate-bson
    resource: https://crates.io/crates/bson/3.1.0
    title: "bson::RawDocument::get and Bson::into_relaxed_extjson behind serde_json-1"
tags:
  - rust
  - mongodb
  - arrow
  - shm
---

# t11 — Implement streaming BSON-to-Arrow IPC `ShmRegion` export preserving zero-row schemas

## Objective & Scope Boundary

Create `src/rs/vertebra-mongodb/src/arrow_export.rs` and add `pub mod arrow_export;` to `lib.rs`. It streams projected fields from `bson::RawDocument` directly into `vertebra_db::arrow_shm::ShmArrowStreamWriter` (cutting peak RAM by ~3–4x compared to draining full `bson::Document`s) and writes unregistered `VTBARROW` IPC shared-memory regions [^mssql-arrow] [^db-arrow-shm].

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/arrow_export.rs:250-297` — `StreamWriter` finalization and `write_shm_arrow_region_unregistered` calls.
- `src/rs/vertebra-db/src/arrow_shm.rs:105-137` — `write_shm_arrow_region_unregistered` returning `(name, payload_len, Arc<ShmRegion>)`.
- `src/rs/vertebra-db/src/arrow_shm.rs:266-457` — `ShmArrowStreamWriter` (`create`, `append_ipc_frame`, `append_raw_stream_chunk`, `finish_unregistered`).
- `src/rs/vertebra-db/src/py_broker.rs:13-24` — `next_shm_name(prefix, separator)` [^db-py-broker].

## Symbol & Signature Contracts

```rust
pub const DEFAULT_ARROW_BATCH_ROWS: usize = 4_096;
pub type ShmArrowBatchPart = (String, usize, usize, std::sync::Arc<vertebra_core::shm::ShmRegion>);
```

The tuple holds `(shm_name, byte_len, row_count, region)`, matching `construct_py_arrow_cursor`.

- `pub fn next_mongodb_shm_name() -> String` (calls `next_shm_name("/vtb-mg", '-')`).
- `pub struct StreamingArrowExporter` wrapping `vertebra_db::arrow_shm::ShmArrowStreamWriter`, `Vec<ArrowFieldSpec>`, `Arc<arrow_schema::Schema>`, and per-column Arrow builders:
  - `pub fn new(specs: Vec<ArrowFieldSpec>) -> Result<Self, MongoError>` — writes the IPC schema frame immediately via `ShmArrowStreamWriter::create` so zero-row streams keep every declared field.
  - `pub fn push_raw_document(&mut self, raw_doc: &bson::RawDocument) -> Result<(), MongoError>` — extracts only projected fields via `lookup_dotted_raw_field(raw_doc, &spec.path)` (`RawDocument::get`) without decoding unprojected fields; flushes a `RecordBatch` into `ShmArrowStreamWriter` every `DEFAULT_ARROW_BATCH_ROWS` rows.
  - `pub fn finish(self) -> Result<ShmArrowBatchPart, MongoError>` — flushes remaining rows and calls `writer.finish_unregistered()`.
- `pub fn documents_to_record_batch(docs: &[bson::Document], specs: &[ArrowFieldSpec]) -> Result<RecordBatch, MongoError>`
- `pub fn documents_to_shm_arrow(docs: &[bson::Document], specs: &[ArrowFieldSpec]) -> Result<ShmArrowBatchPart, MongoError>`
- `pub fn raw_documents_to_shm_arrow(raw_docs: &[Vec<u8>], specs: &[ArrowFieldSpec]) -> Result<ShmArrowBatchPart, MongoError>` (streams through `StreamingArrowExporter`).

## Edge Cases & Error Semantics

- Zero documents with specs emit a valid IPC stream containing the declared schema and zero rows (`RecordBatch::new_empty(schema)` / schema-only `ShmArrowStreamWriter` + EOS).
- `Utf8`: strings as-is; `ObjectId` as hex; `Decimal128` as decimal text; other scalars formatted directly; documents and arrays serialized as Relaxed Extended JSON; `Null`, `Undefined`, or missing as Arrow null.
- `Int32` and `Int64`: `Int32` widens to `Int64`; an `Int64` out of `i32` range in an `Int32` column raises `DataError`.
- `Float64`: accepts `Double`, `Int32`, `Int64`; other values raise `DataError`.
- `TimestampUsUtc`: `bson::DateTime` milliseconds times `1_000` with `checked_mul`; overflow raises `DataError`.
- `Binary`: `Binary.bytes` or the 12 `ObjectId` bytes.
- `Json`: serialize Relaxed Extended JSON without `value.clone()` before `into_relaxed_extjson()` — convert borrowed `RawBsonRef<'_>` directly into an owned `bson::Bson` (only for the extracted field) or serialize `&bson::Bson` via a borrowed Relaxed Extended JSON helper (requiring `bson` feature `serde_json-1` from `t01`, keeping `clippy::redundant_clone` clean) [^crate-bson].
- SHM allocation errors carry the segment name and OS detail, with no anonymous-memory fallback.

## Public-Seam Test Blueprint

Inline `#[cfg(test)] mod tests` in `arrow_export.rs`:

1. `test_explicit_schema_all_column_types_and_ipc_roundtrip` — all eight types stream via `StreamingArrowExporter` to a `ShmRegion`; `arrow_ipc::reader::StreamReader` reads back values and null bitmaps.
2. `test_zero_row_preserves_explicit_schema` — zero pushed rows with three fields reads back `num_rows() == 0` and identical fields.
3. `test_streaming_multi_batch_flush_and_projection` — pushing more than `DEFAULT_ARROW_BATCH_ROWS` (or a small test flush size) raw documents with extra unprojected fields produces all rows across multiple IPC batches with only projected fields parsed.
4. `test_coercion_errors` — `Int64` overflow into `Int32` and a string in a `Float64` column raise `DataError`.
5. `test_json_column_uses_relaxed_extjson` — `{"n": Int64(5)}` serializes as `{"n":5}` without cloning before `into_relaxed_extjson()`.
6. `test_raw_documents_to_shm_arrow` — raw bytes give the same IPC output as decoded documents.
7. `test_shm_name_prefix` — names start with `/vtb-mg-`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --lib arrow_export:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets --quiet -- -D warnings
```

## Acceptance Criteria

- [ ] `StreamingArrowExporter` streams projected `RawDocument` fields directly into `ShmArrowStreamWriter` without full-document decode or `value.clone()` before `into_relaxed_extjson()`.
- [ ] All eight column types export and zero-row exports keep the declared schema.
- [ ] Regions use the `/vtb-mg-` prefix and unregistered ownership.
- [ ] `arrow_export::` tests and `cargo clippy` pass.

## Notes & Discoveries

None.

[^mssql-arrow]: `src/rs/vertebra-mssql/src/arrow_export.rs` — `VTBARROW` `StreamWriter` and `ShmRegion` handoff pattern.
[^db-arrow-shm]: `src/rs/vertebra-db/src/arrow_shm.rs` — `ShmArrowStreamWriter` and `write_shm_arrow_region_unregistered`.
[^db-py-broker]: `src/rs/vertebra-db/src/py_broker.rs` — `next_shm_name` helper.
[^crate-bson]: https://crates.io/crates/bson/3.1.0
