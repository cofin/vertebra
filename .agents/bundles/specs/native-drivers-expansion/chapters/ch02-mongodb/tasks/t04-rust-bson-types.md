---
type: Task
id: "ch02-mongodb:t04"
chapter_id: ch02-mongodb
title: "Implement PyO3 typed BSON value wrapper classes"
description: "Create src/rs/vertebra-mongodb/src/bson_types.rs exposing frozen free-threaded PyO3 classes for exact BSON scalar and marker types."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t03"
read_set:
  - "src/rs/vertebra-redis/src/py_client.rs:121-140"
  - "src/rs/vertebra-redis/src/lib.rs:63-80"
files:
  - src/rs/vertebra-mongodb/src/bson_types.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/bson_types.rs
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
  - id: redis-py-client
    resource: src/rs/vertebra-redis/src/py_client.rs
    title: "Conditional freelist cfg_attr for Py_GIL_DISABLED"
  - id: crate-bson
    resource: https://crates.io/crates/bson/3.1.0
    title: "BSON 3.1.0 scalar types (ObjectId, Decimal128, Binary, Timestamp)"
tags:
  - rust
  - mongodb
  - bson
  - pyo3
---

# t04 — Implement PyO3 typed BSON value wrapper classes

## Objective & Scope Boundary

Create frozen PyO3 wrapper classes in `src/rs/vertebra-mongodb/src/bson_types.rs` and register them inside `_mongodb` in `src/rs/vertebra-mongodb/src/lib.rs`. These classes preserve exact BSON types across Python boundaries without flattening into lossy JSON strings [^crate-bson]. Bidirectional dict-to-BSON encoding lives in `t05`.

## Bounded Read Manifest

- `src/rs/vertebra-redis/src/py_client.rs:121-140` — Free-threaded `#[pyclass]` attributes (`frozen`, `immutable_type`, `weakref`, omitting `freelist` under `Py_GIL_DISABLED`).
- `src/rs/vertebra-redis/src/lib.rs:63-80` — `m.add_class::<...>()` registration inside `#[pymodule(gil_used = false)]`.

## Symbol & Signature Contracts

All classes use `module = "vertebra._mongodb"` and `frozen`:

- `ObjectId`:
  - `#[new] fn new(value: Option<&Bound<'_, PyAny>>) -> PyResult<Self>` (`None` generates new `bson::oid::ObjectId::new()`; `str` parses 24-char hex; `bytes` requires exact length `12`).
  - `#[getter] fn hex(&self) -> String`
  - `#[getter] fn binary<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes>`
  - `fn generation_timestamp(&self) -> i64` (UTC Unix seconds from first 4 bytes).
  - `__str__`, `__repr__`, `__eq__`, `__hash__`.
- `Decimal128`:
  - `#[new] fn new(value: &Bound<'_, PyAny>) -> PyResult<Self>` (accepts `str`, `decimal.Decimal` via `str()`, or 16-byte `bytes` via `from_bytes`).
  - `#[getter] fn bytes<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes>`
  - `fn to_decimal(&self, py: Python<'_>) -> PyResult<Py<PyAny>>` (calls `decimal.Decimal(str(self))`).
  - `__str__`, `__repr__`, `__eq__`, `__hash__`.
- `Int64`:
  - `#[new] fn new(value: i64) -> Self`, `#[getter] fn value(&self) -> i64`, `__int__`, `__str__`, `__repr__`, `__eq__`, `__hash__`.
- `Int32`:
  - `#[new] fn new(value: i32) -> Self`, `#[getter] fn value(&self) -> i32`, `__int__`, `__str__`, `__repr__`, `__eq__`, `__hash__`.
- `BsonBinary`:
  - `#[new] fn new(data: Vec<u8>, subtype: u8 = 0) -> Self` (default `subtype = 0` Generic).
  - `#[getter] fn data<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes>`
  - `#[getter] fn subtype(&self) -> u8`
  - `__bytes__`, `__len__`, `__repr__`, `__eq__`, `__hash__`.
- `BsonTimestamp`:
  - `#[new] fn new(time: u32, increment: u32) -> Self`
  - `#[getter] fn time(&self) -> u32`, `#[getter] fn increment(&self) -> u32`
  - `__repr__`, `__eq__`, `__hash__`.
- `BsonRegex`:
  - `#[new] fn new(pattern: String, options: String = "") -> Self`
  - `#[getter] fn pattern(&self) -> &str`, `#[getter] fn options(&self) -> &str`
  - `__repr__`, `__eq__`, `__hash__`.
- `BsonJavaScript`:
  - `#[new] fn new(code: String, scope_bson: Option<Vec<u8>> = None) -> Self` (stores optional raw encoded BSON bytes for `Send + Sync` safety without holding `Py<PyDict>` across threads).
  - `#[getter] fn code(&self) -> &str`
  - `#[getter] fn has_scope(&self) -> bool`
  - `pub(crate) fn scope_bytes(&self) -> Option<&[u8]>`
  - `__repr__`, `__eq__`.
- `BsonSymbol`:
  - `#[new] fn new(value: String) -> Self`, `#[getter] fn value(&self) -> &str`, `__str__`, `__repr__`, `__eq__`, `__hash__`.
- Marker classes `MinKey`, `MaxKey`, `BsonUndefined`:
  - `#[new] fn new() -> Self`, `__repr__`, `__eq__`, `__hash__`.
- `pub fn register_bson_types(m: &Bound<'_, PyModule>) -> PyResult<()>` called from `lib.rs`.

## Edge Cases & Error Semantics

- Invalid `ObjectId` hex length, non-hex character, or byte length other than `12` raises canonical `DataError` via `MongoError::data`.
- Invalid `Decimal128` string or byte length not equal to `16` raises `DataError`.
- Every `#[pyclass]` is `Send + Sync` and `frozen` so free-threaded `3.14t`/`3.15t` concurrent reads require zero locks [^redis-py-client].
- `ObjectId`, `Decimal128`, `Int32`, `Int64`, `BsonBinary`, `BsonTimestamp`, `BsonRegex`, and `BsonSymbol` hash identically for equal values so they work safely as Python dict keys or set members.
- `Int64` and `Int32` implement `__eq__` returning `true` when compared to identical wrapper type with equal integer value and `false` otherwise (preserving strict type distinction between `Int32(1)` and `Int64(1)`).

## Public-Seam Test Blueprint

Inline `#[cfg(test)] mod tests` in `src/rs/vertebra-mongodb/src/bson_types.rs`:

1. `test_object_id_generation_hex_bytes_and_invalid` — verify auto-generation produces 24-char hex, round-trips `hex` and 12-byte `binary`, rejects bad hex and 11-byte input.
2. `test_decimal128_roundtrip_and_to_decimal` — verify `"123.4500"`, `bytes`, and `to_decimal()` return matching `decimal.Decimal` preserving scale; reject 15-byte input.
3. `test_int32_int64_type_distinction_and_hash` — verify `Int32(42)` is not equal to `Int64(42)` while equal values share hashes.
4. `test_binary_timestamp_regex_js_symbol_markers` — verify subtype retention (`0`, `4`, `128`), `BsonTimestamp(time, inc)`, `BsonRegex` flags, `MinKey`/`MaxKey`/`BsonUndefined` equality.

## Verification

```bash
# Run typed BSON wrapper unit tests
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb bson_types::tests --quiet

# Check clippy with warnings denied
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets -- -D warnings
```

## Acceptance Criteria

- [ ] All 12 typed BSON PyO3 wrapper classes are `frozen`, `Send + Sync`, and registered in `vertebra._mongodb`.
- [ ] Invalid `ObjectId` and `Decimal128` inputs raise `DataError`.
- [ ] Inline `bson_types::tests` and `cargo clippy` pass cleanly.

## Notes & Discoveries

Storing `scope_bson: Option<Vec<u8>>` on `BsonJavaScript` avoids storing `Py<PyDict>` inside a frozen `Sync` class; `t05` decodes `scope` into a Python `dict` when exposing `scope` on decoded values.

[^redis-py-client]: `src/rs/vertebra-redis/src/py_client.rs` — Free-threaded `#[pyclass]` attributes.
[^crate-bson]: https://crates.io/crates/bson/3.1.0
