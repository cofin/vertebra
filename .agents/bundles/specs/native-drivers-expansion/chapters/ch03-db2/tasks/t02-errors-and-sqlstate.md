---
type: Task
id: "ch03-db2:t02"
chapter_id: ch03-db2
title: "Implement Db2 error classification and SQLSTATE mapping"
description: "Add Db2ErrorKind, Db2Error, SQLSTATE/SQLCODE mapping, and canonical vertebra._vertebra exception translation with unit tests."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t01"
read_set:
  - "src/rs/vertebra-mssql/src/errors.rs:1-90"
  - "src/rs/vertebra-db/src/py_errors.rs:1-65"
files:
  - src/rs/vertebra-db2/src/errors.rs
tests: []
estimated_loc: 210
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: mssql-errors
    resource: src/rs/vertebra-mssql/src/errors.rs
    title: "Reference error kind enum and SQLSTATE mapping"
  - id: py-errors
    resource: src/rs/vertebra-db/src/py_errors.rs
    title: "Canonical Python database exception resolver"
tags:
  - db2
  - rust
  - errors
---

# Implement Db2 error classification and SQLSTATE mapping

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/errors.rs` to normalize Db2 SQLSTATE, SQLCODE, DRDA security, transport, and broker failures into canonical `vertebra._vertebra` exception classes [^py-errors]. Include inline `#[cfg(test)] mod tests` verifying every error mapping branch and secret-free formatting. Do not define custom Python exception subclasses outside `vertebra._vertebra`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/errors.rs:1-90`
- `src/rs/vertebra-db/src/py_errors.rs:1-65`

## Symbol & Signature Contracts

Modeled on `src/rs/vertebra-mssql/src/errors.rs` [^mssql-errors].

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Db2ErrorKind {
    Database,
    Interface,
    Data,
    NotFound,
    Operational,
    ConnectionFailure,
    PoolExhausted,
    QueryCancelled,
    SerializationFailure,
    Integrity,
    Internal,
    Programming,
    NotSupported,
}

#[derive(Clone, Debug, thiserror::Error)]
#[error("{message}")]
pub struct Db2Error {
    pub kind: Db2ErrorKind,
    pub message: String,
    pub sqlstate: Option<String>,
    pub vendor_code: Option<i64>,
    pub is_transient: bool,
}
```

- Provide constructors `new`, `config` (`Interface`, `"08000"`), `auth` (`Interface`, `"28000"`), `programming` (`Programming`, `"42000"`), `data` (`Data`, `"22000"`), and `not_found` (`NotFound`, `"02000"`).
- Also provide `not_supported` (`NotSupported`, `"0A000"`), `cancelled` (`QueryCancelled`, `"57014"`), `connection_failure` (`ConnectionFailure`, `"08006"`, `is_transient = true`), `pool_exhausted` (`PoolExhausted`, `"57011"`, `is_transient = true`), and `internal` (`Internal`, `"58004"`).
- `pub fn classify_sqlstate(sqlstate: &str, sqlcode: Option<i64>) -> (Db2ErrorKind, bool)`:
  - `"02..."` -> `(NotFound, false)`.
  - `"08..."` -> `(ConnectionFailure, true)`.
  - `"0A..."` -> `(NotSupported, false)`.
  - `"22..."` -> `(Data, false)`.
  - `"23..."` -> `(Integrity, false)`.
  - `"28..."` -> `(Interface, false)`.
  - `"40001"` / `"40003"` or SQLCODE `-911` -> `(SerializationFailure, true)`.
  - `"42..."` -> `(Programming, false)`.
  - `"57014"` or SQLCODE `-952` -> `(QueryCancelled, false)`.
  - `"57011"` / `"57019"` / `"57033"` or SQLCODE `-913` -> `(Operational, true)`.
  - `"58..."` -> `(Internal, false)`.
  - Fallback -> `(Database, false)`.
- `pub fn db2_error_to_py(py: Python<'_>, err: Db2Error) -> PyErr` using `resolve_db_exceptions` and `instantiate_db_exc` so `.sqlstate`, `.vendor_code`, and `.is_transient` are populated.
- Implement `From<BrokerError> for Db2Error` and `From<std::io::Error> for Db2Error` (marking `TimedOut`, `ConnectionReset`, `ConnectionAborted`, `BrokenPipe`, and `Interrupted` transient).

## Edge Cases & Error Semantics

- Trim whitespace and uppercase 5-character SQLSTATE inputs before matching; handle short or empty SQLSTATE safely without panicking.
- SQLCODE `-952` (query interrupt) maps to `QueryCancelled` even when SQLSTATE is absent.
- SQLCODE `-30082` (security processing failed) maps to `Interface` (`is_transient = false`) so callers never retry bad Kerberos tokens or passwords.
- Reject negative overflow or missing vendor codes cleanly (`vendor_code: Option<i64>`).
- Never embed raw password strings or Kerberos token bytes inside `Db2Error.message`.

## Public-Seam Test Blueprint

Add inline `#[cfg(test)] mod tests` covering:
- `test_classify_sqlstate_matrix`: checks `02000`, `08001`, `0A000`, `22003`, `23505`, `28000`, `40001`, `42601`, `57014`, `57019`, `58004`, and unknown states.
- `test_classify_sqlcode_overrides`: checks `-911` (`SerializationFailure`), `-913` (`Operational`, transient), `-952` (`QueryCancelled`), and `-30082` (`Interface`, non-transient).
- `test_short_and_lowercase_sqlstate_safe`: verifies empty, 1-char, and lowercase inputs.
- `test_db2_error_to_py_sets_attributes`: initializes Python test interpreter and asserts exception kind, `sqlstate`, `vendor_code`, and `is_transient`.
- `test_io_error_transience`: distinguishes transient reset/timeout from non-transient permission errors.

## Verification

Full workspace compilation runs once `t13` (`lib.rs`) and `t22` (`src/rs/Cargo.toml`) wire the crate; run after `t22`:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 errors::tests --quiet
```

## Acceptance Criteria

- All 13 `Db2ErrorKind` variants resolve to their canonical `vertebra._vertebra` exception classes.
- `classify_sqlstate` handles Db2 LUW SQLSTATE prefixes and SQLCODE overrides (`-911`, `-913`, `-952`, `-30082`).
- Inline unit tests verify all branches and run clean under `cargo test`.

## Notes & Discoveries

- Map `justybase-db2` error variants directly in `transport.rs` using `classify_sqlstate` so `errors.rs` stays compact and easy to test offline.

[^mssql-errors]: `src/rs/vertebra-mssql/src/errors.rs` — Reference error classification pattern.
[^py-errors]: `src/rs/vertebra-db/src/py_errors.rs` — Shared canonical Python exception resolver.
