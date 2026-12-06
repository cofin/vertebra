---
type: Task
id: "ch02-mongodb:t06"
chapter_id: ch02-mongodb
title: "Implement Python-to-BSON encoding, encode_bson, bson_size, and bson_type_name"
description: "Create src/rs/vertebra-mongodb/src/bson_encode.rs converting Python values into bson::Bson with size and depth limits and exporting encode_bson, bson_size, and bson_type_name."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t05"
read_set:
  - "src/rs/vertebra-redis/src/lib.rs:26-80"
  - "src/rs/vertebra-db/src/py_errors.rs:217-251"
files:
  - src/rs/vertebra-mongodb/src/bson_encode.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/bson_encode.rs
estimated_loc: 280
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T22:00:00Z"
sources:
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-22 typed BSON conversion"
  - id: crate-bson
    resource: https://crates.io/crates/bson/3.1.0
    title: "BSON 3.1.0 Document and Bson enum"
tags:
  - rust
  - mongodb
  - bson
  - codec
---

# t06 — Implement Python-to-BSON encoding, `encode_bson`, `bson_size`, and `bson_type_name`

## Objective & Scope Boundary

Implement Python-to-BSON conversion in `src/rs/vertebra-mongodb/src/bson_encode.rs`, add `pub mod bson_encode;` to `lib.rs`, and export `encode_bson`, `bson_size`, and `bson_type_name` [^root-spec]. Decoding lives in `t07`.

## Bounded Read Manifest

- `src/rs/vertebra-redis/src/lib.rs:26-80` — `#[pyfunction]` registration with `m.add_function`.
- `src/rs/vertebra-db/src/py_errors.rs:217-251` — Canonical `DataError` raising.

## Symbol & Signature Contracts

```rust
pub const MAX_BSON_OBJECT_SIZE: usize = 16 * 1024 * 1024;
pub const MAX_BSON_NESTING_DEPTH: usize = 128;
```

- `pub fn py_to_bson(obj: &Bound<'_, PyAny>, depth: usize) -> Result<bson::Bson, MongoError>`
- `pub fn py_mapping_to_document(obj: &Bound<'_, PyAny>) -> Result<bson::Document, MongoError>`
- `pub fn py_seq_to_documents(obj: &Bound<'_, PyAny>) -> Result<Vec<bson::Document>, MongoError>`
- `pub fn encode_document_checked(doc: &bson::Document) -> Result<Vec<u8>, MongoError>`
- `#[pyfunction] encode_bson(doc) -> PyResult<Py<PyBytes>>`
- `#[pyfunction] bson_size(doc) -> PyResult<usize>` (equals `len(encode_bson(doc))`)
- `#[pyfunction] bson_type_name(value) -> PyResult<&'static str>` returning MongoDB `$type` aliases: `"null"`, `"bool"`, `"int"`, `"long"`, `"double"`, `"string"`, `"binData"`, `"objectId"`, `"date"`, `"decimal"`, `"timestamp"`, `"regex"`, `"javascript"`, `"javascriptWithScope"`, `"symbol"`, `"undefined"`, `"minKey"`, `"maxKey"`, `"array"`, `"object"`.
- `pub fn register_bson_encode(m: &Bound<'_, PyModule>) -> PyResult<()>` called from `lib.rs`.

## Edge Cases & Error Semantics

- Check `bool` before `int` because `bool` subclasses `int`.
- Plain `int` encodes as `Int32` inside `i32` range, else `Int64`; beyond `i64` raises `DataError`.
- Non-string keys and keys containing `\0` raise `DataError`.
- `datetime.datetime` converts to UTC milliseconds; naive values are treated as UTC.
- `uuid.UUID` encodes as `Binary` subtype `4`; `decimal.Decimal` via `Decimal128::from_str`; `re.Pattern` via `bson::Regex`.
- Documents over `MAX_BSON_OBJECT_SIZE` or deeper than `MAX_BSON_NESTING_DEPTH` raise `DataError`.
- Cache stdlib type handles (`datetime.datetime`, `uuid.UUID`, `decimal.Decimal`, `re.Pattern`) with `PyOnceLock`.

## Public-Seam Test Blueprint

Inline `#[cfg(test)] mod tests` in `bson_encode.rs`:

1. `test_encode_scalars_wrappers_and_stdlib_types` — every Python and wrapper type maps to the expected `Bson` variant.
2. `test_bson_size_matches_encoded_length` — empty, nested, and binary documents.
3. `test_int_overflow_nul_key_and_depth_limit` — `2**63`, a NUL key, and depth `130` raise `DataError`.
4. `test_bson_type_name_aliases` — every supported input returns its `$type` alias.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --lib bson_encode:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets --quiet -- -D warnings
```

## Acceptance Criteria

- [ ] `encode_bson`, `bson_size`, and `bson_type_name` export from `vertebra._mongodb`.
- [ ] Overflow, NUL keys, depth, and size limits raise `DataError`.
- [ ] `bson_encode::` tests and `cargo clippy` pass.

## Notes & Discoveries

None.

[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-22 typed BSON conversion.
[^crate-bson]: https://crates.io/crates/bson/3.1.0
