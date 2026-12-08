---
type: Task
id: "ch02-mongodb:t05"
chapter_id: ch02-mongodb
title: "Implement binary, timestamp, regex, code, symbol, and marker BSON wrappers"
description: "Create src/rs/vertebra-mongodb/src/bson_markers.rs exposing BsonBinary, BsonTimestamp, BsonRegex, BsonJavaScript, BsonSymbol, MinKey, MaxKey, and BsonUndefined."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t04"
read_set:
  - "src/rs/vertebra-redis/src/py_client.rs:121-140"
files:
  - src/rs/vertebra-mongodb/src/bson_markers.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/bson_markers.rs
estimated_loc: 240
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
    title: "Free-threaded pyclass attributes"
  - id: crate-bson
    resource: https://crates.io/crates/bson/3.1.0
    title: "BSON 3.1.0 Binary, Timestamp, Regex, and JavaScriptCodeWithScope"
tags:
  - rust
  - mongodb
  - bson
  - pyo3
---

# t05 — Implement binary, timestamp, regex, code, symbol, and marker BSON wrappers

## Objective & Scope Boundary

Create eight frozen PyO3 classes in `src/rs/vertebra-mongodb/src/bson_markers.rs`, add `pub mod bson_markers;` to `lib.rs`, and register them in `_mongodb` [^crate-bson]. Encoding and decoding live in `t06` and `t07`.

## Bounded Read Manifest

- `src/rs/vertebra-redis/src/py_client.rs:121-140` — `#[pyclass]` attributes for free-threaded builds [^redis-py-client].

## Symbol & Signature Contracts

All classes use `#[pyclass(module = "vertebra._mongodb", frozen, immutable_type)]` with no `Py` prefix on Rust struct names (required for free-threaded `3.14t`/`3.15t` and `test_freethreaded_gil.py::_IMMUTABLE_PYCLASSES`):

- `BsonBinary`: `#[new] fn new(data: Vec<u8>, subtype: u8 = 0)`, `#[getter] data`, `#[getter] subtype`, `__bytes__`, `__len__`, `__repr__`, `__eq__`, `__hash__`.
- `BsonTimestamp`: `#[new] fn new(time: u32, increment: u32)`, getters `time` and `increment`, `__repr__`, `__eq__`, `__hash__`.
- `BsonRegex`: `#[new] fn new(pattern: String, options: String = "")`, getters `pattern` and `options`, `__repr__`, `__eq__`, `__hash__`.
- `BsonJavaScript`: `#[new] fn new(code: String, scope_bson: Option<Vec<u8>> = None)`, `#[getter] code`, `#[getter] has_scope`, `pub(crate) fn scope_bytes(&self) -> Option<&[u8]>`, `__repr__`, `__eq__`. Raw scope bytes avoid holding `Py<PyDict>` in a `Sync` class.
- `BsonSymbol`: `#[new] fn new(value: String)`, `#[getter] value`, `__str__`, `__repr__`, `__eq__`, `__hash__`.
- `MinKey`, `MaxKey`, `BsonUndefined`: `#[new] fn new()`, `__repr__`, `__eq__`, `__hash__`.
- `pub fn register_bson_markers(m: &Bound<'_, PyModule>) -> PyResult<()>` called from `lib.rs`.

## Edge Cases & Error Semantics

- `BsonJavaScript` with `scope_bson` that fails `RawDocumentBuf::from_bytes` raises `DataError`.
- `BsonRegex` sorts option flags so equal regexes hash equally.
- Marker instances compare equal to other instances of the same class only.

## Public-Seam Test Blueprint

Inline `#[cfg(test)] mod tests` in `bson_markers.rs`:

1. `test_binary_subtypes_and_len` — subtypes `0`, `4`, `128` are kept; `len()` matches data.
2. `test_timestamp_regex_symbol_equality_and_hash` — equal values share hashes; regex option order does not matter.
3. `test_javascript_scope_validation` — valid scope bytes set `has_scope`; truncated bytes raise `DataError`.
4. `test_marker_equality` — `MinKey() == MinKey()`, `MinKey() != MaxKey()`, `BsonUndefined()` equal to itself.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --lib bson_markers:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets --quiet -- -D warnings
```

## Acceptance Criteria

- [ ] Eight `frozen`, `immutable_type` wrappers (without `Py` prefixes) register in `vertebra._mongodb`.
- [ ] Invalid JavaScript scope bytes raise `DataError`.
- [ ] `bson_markers::` tests and `cargo clippy` pass.

## Notes & Discoveries

None.

[^redis-py-client]: `src/rs/vertebra-redis/src/py_client.rs` — Free-threaded `#[pyclass]` attributes.
[^crate-bson]: https://crates.io/crates/bson/3.1.0
