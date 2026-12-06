---
type: Task
id: "ch03-db2:t02"
chapter_id: ch03-db2
title: "Implement Db2 error classification and SQLSTATE mapping"
description: "Add the local Db2ErrorKind and Db2Error, SQLSTATE/SQLCODE classification, upstream error mapping, and canonical vertebra._vertebra exception translation."
worksheet_format: full
status: stable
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
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 240
plan_revision: 4
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: mssql-errors
    resource: src/rs/vertebra-mssql/src/errors.rs
    title: "Reference error kind enum and SQLSTATE mapping"
  - id: py-errors
    resource: src/rs/vertebra-db/src/py_errors.rs
    title: "Canonical Python database exception resolver"
  - id: crate-justybase-db2
    resource: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
    title: "Pure-Rust DRDA client crate for IBM Db2 LUW"
tags:
  - db2
  - rust
  - errors
---

# Implement Db2 error classification and SQLSTATE mapping

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/errors.rs` and add `pub mod errors;` to `src/lib.rs`. The module follows the `vertebra-mssql` error enum pattern [^mssql-errors] and normalizes SQLSTATE, SQLCODE, upstream `justybase_db2::Db2Error`, I/O, and broker failures into canonical `vertebra._vertebra` exceptions [^py-errors]. Inline `#[cfg(test)] mod tests` covers every branch.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/errors.rs:1-90`
- `src/rs/vertebra-db/src/py_errors.rs:1-65`

## Symbol & Signature Contracts

The local types share names with upstream re-exports, so reference upstream types by path (`justybase_db2::Db2Error`, `justybase_db2::Db2ErrorKind`) and never `use` them unqualified.

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Db2ErrorKind {
    Database, Interface, Data, NotFound, Operational, ConnectionFailure, PoolExhausted,
    QueryCancelled, SerializationFailure, Integrity, Internal, Programming, NotSupported,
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

- Constructors: `new`, `config` (`Interface`, `08000`), `auth` (`Interface`, `28000`), `programming` (`42000`), `data` (`22000`), `not_found` (`02000`), `not_supported` (`0A000`), `cancelled` (`57014`), `connection_failure` (`08006`, transient), `pool_exhausted` (`57011`, transient), `internal` (`58004`).
- `pub fn classify_sqlstate(sqlstate: &str, sqlcode: Option<i64>) -> (Db2ErrorKind, bool)`: `02` NotFound; `08` ConnectionFailure (transient); `0A` NotSupported; `22` Data; `23` Integrity; `28` Interface; `40001`/`40003` or SQLCODE `-911` SerializationFailure (transient); `42` Programming; `57014` or SQLCODE `-952` QueryCancelled; `57011`/`57019`/`57033` or SQLCODE `-913` Operational (transient); SQLCODE `-30082` Interface (non-transient); `58` Internal; otherwise Database.
- `impl From<justybase_db2::Db2Error> for Db2Error`: `SqlServer` and `ServerResponse` use `classify_sqlstate(sql_state, sql_code)`; `InvalidConfiguration` maps to `config`; `AuthenticationFailed` and `AuthorizationFailed` map to `auth`; `Transport` and `ConnectionClosed` map to `connection_failure`; `DatabaseNotFound` maps to `config`; `ParameterConversion` maps to `data`; `PoolTimeout` and `PoolExhausted` map to `pool_exhausted`; `Unsupported` maps to `not_supported`; `Protocol`, `ResourceLimit`, and `Other` map to `internal`. Add a `_` arm because the upstream enum is `#[non_exhaustive]` [^crate-justybase-db2].
- `pub fn db2_error_to_py(py: Python<'_>, err: Db2Error) -> PyErr` via `resolve_db_exceptions` and `instantiate_db_exc`, populating `.sqlstate`, `.vendor_code`, and `.is_transient`.
- `From<BrokerError>` and `From<std::io::Error>` (`TimedOut`, `ConnectionReset`, `ConnectionAborted`, `BrokenPipe`, `Interrupted` are transient).

## Edge Cases & Error Semantics

- Trim and uppercase SQLSTATE; empty or short inputs fall through without panicking.
- SQLCODE `-952` maps to `QueryCancelled` even without a SQLSTATE.
- Messages never include passwords or token bytes; upstream messages pass through unchanged because upstream redacts credentials.

## Public-Seam Test Blueprint

- `test_classify_sqlstate_matrix` (`02000`, `08001`, `0A000`, `22003`, `23505`, `28000`, `40001`, `42601`, `57014`, `57019`, `58004`, unknown).
- `test_classify_sqlcode_overrides` (`-911`, `-913`, `-952`, `-30082`).
- `test_short_and_lowercase_sqlstate_safe`.
- `test_upstream_error_kind_mapping` (builds `justybase_db2::Db2Error::new(kind, msg)` per kind).
- `test_db2_error_to_py_sets_attributes`.
- `test_io_error_transience`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib errors:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- All 13 local kinds resolve to canonical `vertebra._vertebra` classes.
- Every upstream `Db2ErrorKind` variant has a mapping, plus a fallback arm.
- `src/lib.rs` declares `pub mod errors;`.

## Notes & Discoveries

- `transport.rs` (`t08`) relies on the `From<justybase_db2::Db2Error>` impl rather than a separate mapper.

[^mssql-errors]: `src/rs/vertebra-mssql/src/errors.rs` — Reference error kind enum and SQLSTATE mapping.
[^py-errors]: `src/rs/vertebra-db/src/py_errors.rs` — Canonical Python database exception resolver.
[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3 — Pure-Rust DRDA client crate for IBM Db2 LUW.
