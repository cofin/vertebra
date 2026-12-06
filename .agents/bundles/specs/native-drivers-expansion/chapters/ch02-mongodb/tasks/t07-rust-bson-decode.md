---
type: Task
id: "ch02-mongodb:t07"
chapter_id: ch02-mongodb
title: "Implement BSON-to-Python decoding and decode_bson"
description: "Create src/rs/vertebra-mongodb/src/bson_decode.rs converting bson::Bson documents into Python values with DecodeOptions and exporting decode_bson."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t06"
read_set:
  - "src/rs/vertebra-redis/src/lib.rs:26-80"
files:
  - src/rs/vertebra-mongodb/src/bson_decode.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/bson_decode.rs
estimated_loc: 260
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
    title: "BSON 3.1.0 RawDocumentBuf validation and Bson enum"
tags:
  - rust
  - mongodb
  - bson
  - codec
---

# t07 — Implement BSON-to-Python decoding and `decode_bson`

## Objective & Scope Boundary

Implement BSON-to-Python conversion in `src/rs/vertebra-mongodb/src/bson_decode.rs`, add `pub mod bson_decode;` to `lib.rs`, and export `decode_bson` [^root-spec]. Arrow export lives in `t10` and `t11`.

## Bounded Read Manifest

- `src/rs/vertebra-redis/src/lib.rs:26-80` — `#[pyfunction]` registration.

## Symbol & Signature Contracts

```rust
#[derive(Clone, Copy, Debug, Default)]
pub struct DecodeOptions {
    pub preserve_int_types: bool,
    pub preserve_binary: bool,
    pub uuid_standard: bool,
}
```

- `pub fn parse_uuid_representation(raw: &str) -> Result<bool, MongoError>` (`"standard"` -> `true`, `"unspecified"` -> `false`, else `ImproperConfiguration`).
- `pub fn bson_to_py<'py>(py: Python<'py>, value: &bson::Bson, opts: DecodeOptions) -> PyResult<Bound<'py, PyAny>>`
- `pub fn document_to_py_dict<'py>(py: Python<'py>, doc: &bson::Document, opts: DecodeOptions) -> PyResult<Bound<'py, PyDict>>`
- `pub fn raw_bytes_to_py_dict<'py>(py: Python<'py>, data: &[u8], opts: DecodeOptions) -> PyResult<Bound<'py, PyDict>>`
- `#[pyfunction] decode_bson(data: &[u8], preserve_int_types: bool = false, preserve_binary: bool = false, uuid_representation: &str = "standard") -> PyResult<Py<PyDict>>`
- `pub fn register_bson_decode(m: &Bound<'_, PyModule>) -> PyResult<()>` called from `lib.rs`.

## Edge Cases & Error Semantics

- `decode_bson` validates with `RawDocumentBuf::from_bytes` and rejects trailing bytes, truncated headers, and invalid UTF-8 with `DataError`.
- `preserve_int_types=False` returns plain `int`; `True` returns `Int32` and `Int64`.
- `preserve_binary=False` returns `bytes` for subtype `0`; other subtypes always return `BsonBinary`.
- With `uuid_standard`, subtype `4` of length `16` decodes to `uuid.UUID`; other cases decode to `BsonBinary` [^crate-bson].
- `JavaScriptCodeWithScope` decodes to `BsonJavaScript` with encoded scope bytes.
- `DbPointer` raises `DataError` (deprecated type with no wrapper).
- `DateTime` decodes to a UTC-aware `datetime.datetime`.

## Public-Seam Test Blueprint

Inline `#[cfg(test)] mod tests` in `bson_decode.rs`:

1. `test_roundtrip_all_standard_and_wrapper_types` — encode with `t06` helpers and decode a document holding every supported type.
2. `test_preserve_int_types_and_binary_flags` — flag combinations return the expected Python types.
3. `test_decode_rejects_truncated_and_trailing_bytes` — malformed payloads raise `DataError`.
4. `test_uuid_representation_parsing` — `"standard"`, `"unspecified"`, and `"java"` (error).

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --lib bson_decode:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets --quiet -- -D warnings
```

## Acceptance Criteria

- [ ] `decode_bson` exports from `vertebra._mongodb`.
- [ ] All BSON types round-trip without lossy JSON conversion.
- [ ] Corrupt buffers raise `DataError`; unknown UUID modes raise `ImproperConfigurationError`.
- [ ] `bson_decode::` tests and `cargo clippy` pass.

## Notes & Discoveries

None.

[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-22 typed BSON conversion.
[^crate-bson]: https://crates.io/crates/bson/3.1.0
