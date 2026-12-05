---
type: Task
id: "ch02-mongodb:t05"
chapter_id: ch02-mongodb
title: "Implement bidirectional BSON codec, encode_bson, decode_bson, bson_size, and bson_type_name"
description: "Create src/rs/vertebra-mongodb/src/bson_codec.rs converting Python values and bson::Bson documents with exact type classification and size measurement."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t04"
read_set:
  - "src/rs/vertebra-redis/src/lib.rs:26-80"
  - "src/rs/vertebra-db/src/py_errors.rs:217-251"
files:
  - src/rs/vertebra-mongodb/src/bson_codec.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/bson_codec.rs
estimated_loc: 245
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
sources:
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-22 typed BSON conversion, encode_bson, and bson_size"
  - id: crate-bson
    resource: https://crates.io/crates/bson/3.1.0
    title: "BSON 3.1.0 Document, RawDocumentBuf, and Bson enum"
tags:
  - rust
  - mongodb
  - bson
  - codec
---

# t05 — Implement bidirectional BSON codec, `encode_bson`, `decode_bson`, `bson_size`, and `bson_type_name`

## Objective & Scope Boundary

Implement Python-to-BSON and BSON-to-Python conversion in `src/rs/vertebra-mongodb/src/bson_codec.rs` and export `encode_bson`, `decode_bson`, `bson_size`, and `bson_type_name` from `vertebra._mongodb` [^root-spec]. Do not implement Arrow export (`t07`) or network calls (`t08`).

## Bounded Read Manifest

- `src/rs/vertebra-redis/src/lib.rs:26-80` — `#[pyfunction]` registration with `m.add_function`.
- `src/rs/vertebra-db/src/py_errors.rs:217-251` — Canonical `DataError` raising pattern.

## Symbol & Signature Contracts

Define in `src/rs/vertebra-mongodb/src/bson_codec.rs`:

```rust
pub const MAX_BSON_OBJECT_SIZE: usize = 16 * 1024 * 1024;
pub const MAX_BSON_NESTING_DEPTH: usize = 128;

#[derive(Clone, Copy, Debug, Default)]
pub struct DecodeOptions {
    pub preserve_int_types: bool,
    pub preserve_binary: bool,
    pub uuid_standard: bool,
}
```

Internal Rust helpers:

- `pub fn py_to_bson(obj: &Bound<'_, PyAny>, depth: usize) -> Result<bson::Bson, MongoError>`
- `pub fn py_mapping_to_document(obj: &Bound<'_, PyAny>) -> Result<bson::Document, MongoError>`
- `pub fn py_seq_to_documents(obj: &Bound<'_, PyAny>) -> Result<Vec<bson::Document>, MongoError>`
- `pub fn bson_to_py<'py>(py: Python<'py>, value: &bson::Bson, opts: DecodeOptions) -> PyResult<Bound<'py, PyAny>>`
- `pub fn document_to_py_dict<'py>(py: Python<'py>, doc: &bson::Document, opts: DecodeOptions) -> PyResult<Bound<'py, PyDict>>`
- `pub fn encode_document_checked(doc: &bson::Document) -> Result<Vec<u8>, MongoError>`

Exported `#[pyfunction]` bindings:

- `encode_bson(doc: &Bound<'_, PyAny>) -> PyResult<Py<PyBytes>>`
- `decode_bson(py: Python<'_>, data: &[u8], preserve_int_types: bool = false, preserve_binary: bool = false, uuid_representation: &str = "standard") -> PyResult<Py<PyDict>>`
- `bson_size(doc: &Bound<'_, PyAny>) -> PyResult<usize>` (returns encoded BSON byte length matching `len(encode_bson(doc))`)
- `bson_type_name(value: &Bound<'_, PyAny>) -> PyResult<&'static str>` (returns MongoDB `$type` alias string: `"null"`, `"bool"`, `"int"`, `"long"`, `"double"`, `"string"`, `"binData"`, `"objectId"`, `"date"`, `"decimal"`, `"timestamp"`, `"regex"`, `"javascript"`, `"javascriptWithScope"`, `"symbol"`, `"undefined"`, `"minKey"`, `"maxKey"`, `"array"`, `"object"`).
- `pub fn register_bson_codec(m: &Bound<'_, PyModule>) -> PyResult<()>` called from `lib.rs`.

## Edge Cases & Error Semantics

- Encoding `bool` MUST run before `int` because Python `bool` subclasses `int`.
- Plain Python `int` encodes as `Bson::Int32` when inside `i32::MIN..=i32::MAX`, `Bson::Int64` when inside `i64::MIN..=i64::MAX`, and raises `DataError` on overflow beyond signed 64-bit bounds.
- Non-string mapping keys raise `DataError`; keys containing interior NUL (`\0`) bytes raise `DataError`.
- `datetime.datetime` converts to UTC milliseconds (`bson::DateTime::from_millis`); naive datetimes assume UTC without consulting local timezone.
- `uuid.UUID` encodes as `Binary` subtype `4` (`BinarySubtype::Uuid`); `decimal.Decimal` encodes via `bson::Decimal128::from_str`; `re.Pattern` encodes via `bson::Regex`.
- Documents exceeding `MAX_BSON_OBJECT_SIZE` (`16 MiB`) or nesting deeper than `MAX_BSON_NESTING_DEPTH` (`128`) raise `DataError` instead of recursing to stack overflow.
- `decode_bson` rejects trailing garbage bytes, truncated headers, invalid UTF-8 strings, and unknown `uuid_representation` (only `"standard"` and `"unspecified"` are valid; anything else raises `ImproperConfigurationError`).
- When `uuid_standard` is `true`, `BinarySubtype::Uuid` (subtype `4`) of length `16` decodes to `uuid.UUID`; other lengths or subtypes decode to `BsonBinary` [^crate-bson].
- On decode of `JavaScriptCodeWithScope`, encode `scope` document bytes into `BsonJavaScript::scope_bson`; also handle `Bson::DbPointer` returning `"dbPointer"` or `DataError` fallback safely.
- Cache imported stdlib type handles (`datetime.datetime`, `datetime.timezone.utc`, `uuid.UUID`, `decimal.Decimal`, `re.Pattern`) with `PyOnceLock` for free-threaded efficiency.

## Public-Seam Test Blueprint

Inline `#[cfg(test)] mod tests` in `src/rs/vertebra-mongodb/src/bson_codec.rs`:

1. `test_roundtrip_all_standard_and_wrapper_types` — encode and decode a document containing `None`, `bool`, `Int32`, `Int64`, `float`, `str`, `bytes`, `ObjectId`, `Decimal128`, `BsonBinary(subtype=128)`, `BsonTimestamp`, `BsonRegex`, `MinKey`, `MaxKey`, `BsonUndefined`, `BsonSymbol`, `BsonJavaScript`, nested `dict`, `list`, UTC `datetime`, and `uuid.UUID`.
2. `test_bson_size_matches_encoded_length` — assert `bson_size(doc) == len(encode_bson(doc))` on empty, nested, and binary documents.
3. `test_preserve_int_types_flag` — assert `preserve_int_types=True` returns `Int32` and `Int64` wrappers while `False` returns plain `int`.
4. `test_int_overflow_and_nul_key_and_depth_limit` — assert `2**63`, NUL key, and depth `130` return `DataError`.
5. `test_decode_rejects_truncated_and_trailing_bytes` — assert malformed byte payloads return `DataError`.
6. `test_bson_type_name_aliases` — assert canonical MongoDB `$type` strings for every supported input type.

## Verification

```bash
# Run BSON codec unit tests
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb bson_codec::tests --quiet

# Check clippy with warnings denied
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets -- -D warnings
```

## Acceptance Criteria

- [ ] `encode_bson`, `decode_bson`, `bson_size`, and `bson_type_name` export from `vertebra._mongodb`.
- [ ] All BSON types round-trip faithfully without lossy JSON conversion.
- [ ] Integer overflow, NUL keys, excessive nesting, oversized payloads, and corrupt buffers raise `DataError`.
- [ ] All `bson_codec::tests` pass and `cargo clippy` reports zero warnings.

## Notes & Discoveries

Use `doc.to_vec()` and `bson::Document::from_reader` (or `bson::RawDocumentBuf::from_bytes` validation in `bson` `3.1.0`) for strict BSON length-prefix validation.

[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-22 typed BSON conversion requirements.
[^crate-bson]: https://crates.io/crates/bson/3.1.0
