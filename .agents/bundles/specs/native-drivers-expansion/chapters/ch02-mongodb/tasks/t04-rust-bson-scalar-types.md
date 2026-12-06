---
type: Task
id: "ch02-mongodb:t04"
chapter_id: ch02-mongodb
title: "Implement ObjectId, Decimal128, Int64, and Int32 PyO3 wrappers"
description: "Create src/rs/vertebra-mongodb/src/bson_types.rs exposing frozen free-threaded PyO3 classes for ObjectId, Decimal128, Int64, and Int32."
worksheet_format: full
status: stable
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
estimated_loc: 250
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
  - id: redis-py-client
    resource: src/rs/vertebra-redis/src/py_client.rs
    title: "Conditional freelist cfg_attr for Py_GIL_DISABLED"
  - id: crate-bson
    resource: https://crates.io/crates/bson/3.1.0
    title: "BSON 3.1.0 ObjectId and Decimal128"
tags:
  - rust
  - mongodb
  - bson
  - pyo3
---

# t04 — Implement `ObjectId`, `Decimal128`, `Int64`, and `Int32` PyO3 wrappers

## Objective & Scope Boundary

Create four frozen PyO3 wrapper classes in `src/rs/vertebra-mongodb/src/bson_types.rs`, add `pub mod bson_types;` to `lib.rs`, and register them in `_mongodb`. They keep exact BSON types across the Python boundary [^crate-bson]. The remaining eight wrappers live in `t05`; encoding lives in `t06`.

## Bounded Read Manifest

- `src/rs/vertebra-redis/src/py_client.rs:121-140` — `#[pyclass]` attributes (`frozen`, `immutable_type`, `weakref`, no `freelist` under `Py_GIL_DISABLED`).
- `src/rs/vertebra-redis/src/lib.rs:63-80` — `m.add_class::<...>()` registration.

## Symbol & Signature Contracts

All classes use `#[pyclass(module = "vertebra._mongodb", frozen, immutable_type)]` with no `Py` prefix on Rust struct names (required for free-threaded `3.14t`/`3.15t` and `test_freethreaded_gil.py::_IMMUTABLE_PYCLASSES`):

- `ObjectId`: `#[new] fn new(value: Option<&Bound<'_, PyAny>>)` (`None` generates; `str` parses 24 hex chars; `bytes` needs length `12`), `#[getter] hex`, `#[getter] binary`, `generation_timestamp() -> i64`, `__str__`, `__repr__`, `__eq__`, `__hash__`.
- `Decimal128`: `#[new] fn new(value: &Bound<'_, PyAny>)` (`str`, `decimal.Decimal`, or 16-byte `bytes`), `#[getter] bytes`, `to_decimal()`, `__str__`, `__repr__`, `__eq__`, `__hash__`.
- `Int64`: `#[new] fn new(value: i64)`, `#[getter] value`, `__int__`, `__str__`, `__repr__`, `__eq__`, `__hash__`.
- `Int32`: `#[new] fn new(value: i32)`, `#[getter] value`, `__int__`, `__str__`, `__repr__`, `__eq__`, `__hash__`.
- Each class exposes `pub(crate) fn inner(&self)` returning the `bson` value for `t06`.
- `pub fn register_bson_types(m: &Bound<'_, PyModule>) -> PyResult<()>` called from `lib.rs`.

## Edge Cases & Error Semantics

- Bad `ObjectId` hex length, non-hex characters, or byte length other than `12` raise `DataError` via `MongoError::data`.
- Bad `Decimal128` strings or byte length other than `16` raise `DataError`.
- Classes are `Send + Sync`, `frozen`, and `immutable_type`, so free-threaded reads need no locks and `test_freethreaded_gil.py::_IMMUTABLE_PYCLASSES` passes [^redis-py-client].
- Equal values hash identically.
- `Int32(1) == Int64(1)` is `False`; equality requires the same wrapper type.

## Public-Seam Test Blueprint

Inline `#[cfg(test)] mod tests` in `bson_types.rs`:

1. `test_object_id_generation_hex_bytes_and_invalid` — generated hex has 24 chars; `hex` and 12-byte `binary` round-trip; bad hex and 11-byte input fail.
2. `test_decimal128_roundtrip_and_to_decimal` — `"123.4500"`, `bytes`, and `to_decimal()` keep scale; 15-byte input fails.
3. `test_int32_int64_type_distinction_and_hash` — `Int32(42) != Int64(42)`; equal values share hashes.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --lib bson_types:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets --quiet -- -D warnings
```

## Acceptance Criteria

- [ ] Four `frozen`, `immutable_type` wrappers (without `Py` prefixes) register in `vertebra._mongodb`.
- [ ] Invalid `ObjectId` and `Decimal128` input raises `DataError`.
- [ ] `bson_types::` tests and `cargo clippy` pass.

## Notes & Discoveries

None.

[^redis-py-client]: `src/rs/vertebra-redis/src/py_client.rs` — Free-threaded `#[pyclass]` attributes.
[^crate-bson]: https://crates.io/crates/bson/3.1.0
