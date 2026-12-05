---
type: Task
id: "ch02-mongodb:t03"
chapter_id: ch02-mongodb
title: "Implement MongoError mapping to canonical Vertebra database exceptions"
description: "Create src/rs/vertebra-mongodb/src/error.rs mapping MongoDB driver, server command codes, and BSON errors to vertebra._vertebra exceptions."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t02"
read_set:
  - "src/rs/vertebra-db/src/py_errors.rs:217-279"
  - "src/rs/vertebra-mssql/src/errors.rs:1-80"
files:
  - src/rs/vertebra-mongodb/src/error.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/error.rs
estimated_loc: 190
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
sources:
  - id: db-py-errors
    resource: src/rs/vertebra-db/src/py_errors.rs
    title: "Canonical Python database exception resolution and instantiation"
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "Runtime exception class resolution from vertebra._vertebra"
  - id: crate-mongodb
    resource: https://crates.io/crates/mongodb/3.10.2
    title: "Official MongoDB Rust driver 3.10.2 error types"
tags:
  - rust
  - mongodb
  - errors
  - pyo3
---

# t03 — Implement `MongoError` mapping to canonical Vertebra database exceptions

## Objective & Scope Boundary

Implement `MongoError` in `src/rs/vertebra-mongodb/src/error.rs` and declare `pub mod error;` in `src/rs/vertebra-mongodb/src/lib.rs`. Every error converts into the canonical `vertebra._vertebra` exception hierarchy with `.vendor_code`, `.sqlstate = None`, and `.is_transient` via `vertebra_db::py_errors` [^db-py-errors] [^adr-004]. Do not define duplicate custom Python exception subclasses.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_errors.rs:217-279` — `resolve_db_exceptions` and `instantiate_db_exc`.
- `src/rs/vertebra-mssql/src/errors.rs:1-80` — Reference `thiserror` driver error enum and `to_py_err` helper.

## Symbol & Signature Contracts

Define in `src/rs/vertebra-mongodb/src/error.rs`:

```rust
#[derive(Debug, thiserror::Error)]
pub enum MongoError {
    #[error("{message}")]
    ImproperConfiguration { message: String },
    #[error("{message}")]
    ConnectionFailure { message: String, vendor_code: Option<i64> },
    #[error("{message}")]
    AuthFailure { message: String, vendor_code: Option<i64> },
    #[error("{message}")]
    DuplicateKey { message: String, vendor_code: Option<i64> },
    #[error("{message}")]
    Cancelled { message: String, vendor_code: Option<i64> },
    #[error("{message}")]
    WriteConflict { message: String, vendor_code: Option<i64> },
    #[error("{message}")]
    NotFound { message: String, vendor_code: Option<i64> },
    #[error("{message}")]
    NotSupported { message: String, vendor_code: Option<i64> },
    #[error("{message}")]
    Programming { message: String, vendor_code: Option<i64> },
    #[error("{message}")]
    Data { message: String },
    #[error("{message}")]
    Interface { message: String },
    #[error("{message}")]
    Operational { message: String, vendor_code: Option<i64>, is_transient: bool },
}
```

Required public methods and trait impls:

- `pub fn classify_command_code(code: i32, message: String, has_transient_label: bool) -> MongoError`
- `pub fn from_driver_error(err: mongodb::error::Error) -> MongoError`
- `pub fn is_transient(&self) -> bool`
- `pub fn vendor_code(&self) -> Option<i64>`
- `pub fn to_py_err(&self, py: Python<'_>) -> PyErr`
- Helper constructors: `config(msg)`, `data(msg)`, `interface(msg)`, `not_supported(msg)`, `programming(msg)`, `auth(msg, code)`, `operational(msg, code, transient)`.
- `impl From<mongodb::error::Error> for MongoError`
- `impl From<bson::error::Error> for MongoError` (maps to `MongoError::Data`).

## Edge Cases & Error Semantics

- Map numeric MongoDB server codes inside `classify_command_code` [^crate-mongodb]. Use these mappings:
  - `18` (`AuthenticationFailed`), `13` (`Unauthorized`) -> `AuthFailure` (`OperationalError`, `is_transient = false`).
  - `11000`, `11001`, `12582` -> `DuplicateKey` (`IntegrityError`, `is_transient = false`).
  - `50` (`MaxTimeMSExpired`), `11601` (`Interrupted`), `11602` -> `Cancelled` (`QueryCancelledError`, `is_transient = true`).
  - `112` (`WriteConflict`) -> `WriteConflict` (`SerializationFailure`, `is_transient = true`).
  - `26` (`NamespaceNotFound`) -> `NotFound` (`NotFoundError`, `is_transient = false`).
  - `115` (`CommandNotSupported`), `303` -> `NotSupported` (`NotSupportedError`, `is_transient = false`).
  - `2` (`BadValue`), `9` (`FailedToParse`), `14` (`TypeMismatch`), `59` (`CommandNotFound`) -> `Programming` (`ProgrammingError`, `is_transient = false`).
  - Any other code with `TransientTransactionError` label -> `WriteConflict` (`SerializationFailure`, `is_transient = true`).
  - All other codes -> `Operational` (`OperationalError`, preserving numeric `vendor_code`).
- In `from_driver_error`, inspect `ErrorKind::Command(cmd)`, `ErrorKind::Write(WriteFailure::WriteError(we))`, `ErrorKind::Authentication { .. }`, `ErrorKind::ServerSelection { .. }`, `ErrorKind::DnsResolve { .. }`, `ErrorKind::Io(_)`, `ErrorKind::InvalidArgument { .. }`, `ErrorKind::BsonSerialization(_)`, `ErrorKind::BsonDeserialization(_)`, and `err.is_network_error()` / `err.contains_label("TransientTransactionError")`.
- Never include raw connection passwords or bearer tokens in formatted error messages.
- Standalone Rust `cargo test` relies on `resolve_db_exceptions` stand-in subclasses when `vertebra._vertebra` is not loaded [^db-py-errors].

## Public-Seam Test Blueprint

Inline `#[cfg(test)] mod tests` in `src/rs/vertebra-mongodb/src/error.rs`:

1. `test_classify_command_codes` — verify all mapped server codes produce the expected `MongoError` variant, `vendor_code`, and `is_transient` flag.
2. `test_transient_transaction_label_maps_to_serialization_failure` — verify unclassified code with `has_transient_label = true` yields `WriteConflict` and `SerializationFailure`.
3. `test_to_py_err_sets_canonical_type_and_attributes` — acquire Python via `Python::attach` and verify `IntegrityError`, `QueryCancelledError`, `ConnectionFailure`, `NotFoundError`, `NotSupportedError`, `ProgrammingError`, `DataError`, `InterfaceError`, `ImproperConfigurationError`, and `OperationalError` along with `.vendor_code`, `.sqlstate is None`, and `.is_transient`.
4. `test_driver_invalid_argument_and_custom_errors` — verify `mongodb::error::Error::custom(...)` converts without panicking.

## Verification

```bash
# Run error mapping unit tests
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb error::tests --quiet

# Check clippy lints on vertebra-mongodb
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets -- -D warnings
```

## Acceptance Criteria

- [ ] `error.rs` maps every specified MongoDB error code and `ErrorKind` to canonical `vertebra._vertebra` exceptions.
- [ ] `.vendor_code`, `.sqlstate`, and `.is_transient` populate accurately on every instantiated `PyErr`.
- [ ] All unit tests in `error::tests` and `cargo clippy` pass cleanly.

## Notes & Discoveries

None at planning time. Verify exact `bson = "=3.1.0"` error type path if `bson::error::Error` replaces `bson::ser::Error` / `bson::de::Error` under `bson` 3.x.

[^db-py-errors]: `src/rs/vertebra-db/src/py_errors.rs` — Canonical exception cache and `instantiate_db_exc`.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Runtime resolution of canonical exception classes.
[^crate-mongodb]: https://crates.io/crates/mongodb/3.10.2
