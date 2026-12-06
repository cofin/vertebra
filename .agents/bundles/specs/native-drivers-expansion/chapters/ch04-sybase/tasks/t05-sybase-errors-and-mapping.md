---
type: Task
id: "ch04-sybase:t05"
chapter_id: ch04-sybase
title: "Implement SybaseError classification and PyO3 exception mapping"
description: "Create errors.rs mapping Sybase EED messages, SQLSTATE values, IO failures, and broker errors to canonical vertebra._vertebra exception classes."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t01"
read_set:
  - "src/rs/vertebra-mssql/src/errors.rs:1-120"
  - "src/rs/vertebra-db/src/py_errors.rs:210-260"
  - "src/rs/vertebra-core/src/broker.rs:105-140"
files:
  - src/rs/vertebra-sybase/src/errors.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/errors.rs
estimated_loc: 280
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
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
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: mssql-errors
    resource: src/rs/vertebra-mssql/src/errors.rs
    title: "Reference error kind enum and PyO3 exception mapper"
  - id: db-py-errors
    resource: src/rs/vertebra-db/src/py_errors.rs
    title: "Canonical vertebra._vertebra exception resolution helpers"
  - id: core-broker
    resource: src/rs/vertebra-core/src/broker.rs
    title: "BrokerError and ShmLeaseTable"
tags:
  - sybase
  - rust
  - errors
  - pyo3
---

# Implement SybaseError classification and PyO3 exception mapping

## Objective & Scope Boundary

Implement structured Sybase error classification and conversion into `vertebra._vertebra` exception classes, with inline `#[cfg(test)] mod tests`. Add `mod errors;` to `lib.rs`. [^mssql-errors] [^db-py-errors] [^core-broker]

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/errors.rs:1-120`
- `src/rs/vertebra-db/src/py_errors.rs:210-260`
- `src/rs/vertebra-core/src/broker.rs:105-140`

## Contracts & Edge Cases

- `pub enum SybaseErrorKind`: `Database`, `Interface`, `Data`, `NotFound`, `Operational`, `ConnectionFailure`, `PoolExhausted`, `QueryCancelled`, `SerializationFailure`, `Integrity`, `Internal`, `Programming`, `NotSupported`.
- `pub struct SybaseError` (`Clone`, `Debug`, `thiserror::Error`): `kind`, `message`, `sqlstate: Option<String>`, `vendor_code: Option<i64>`, `is_transient: bool`, `severity: Option<u8>`, `state: Option<u8>`.
- Constructors: `new`, `config`, `protocol`, `programming`, `data`, `not_found`, `cancelled`, `pool_exhausted`, `auth`, `connection_failure`, `not_supported`, and `from_server_message(msgno: i32, severity: u8, state: u8, sqlstate: Option<&str>, message: impl Into<String>) -> Self`.
- `from_server_message` rules:
  - `4002` (login failed): `Operational`, not transient.
  - `2601`, `2627`, `515`, `546`, `547`: `Integrity`.
  - `1205` (deadlock): `SerializationFailure`, transient.
  - `2762` (DDL inside a chained transaction): `Operational`; message suffix names autocommit and `SET CHAINED OFF`.
  - `102`, `156`, `207`, `208`, `2812`: `Programming`.
  - `220`, `241`, `242`, `245`, `247`, `257`, `8115`: `Data`.
  - SQLSTATE `57014`: `QueryCancelled`, transient.
  - Fallback by SQLSTATE class: `08` `ConnectionFailure`, `22` `Data`, `23` `Integrity`, `40` `SerializationFailure`, `42` `Programming`, `0A` `NotSupported`; then `severity >= 20` `ConnectionFailure`; otherwise `Operational`.
- `From<std::io::Error>` (`ConnectionFailure`, transient) and `From<vertebra_core::broker::BrokerError>` (timeouts map to `PoolExhausted`). No conversion from `vertebra_db` transport errors exists because `vertebra_db::connection` is not compiled in this crate.
- `pub fn sybase_error_to_py(py: Python<'_>, err: SybaseError) -> PyErr` resolves classes with `resolve_db_exceptions` and builds instances with `instantiate_db_exc`, carrying `.sqlstate`, `.vendor_code`, and `.is_transient`.
- `pub const fn is_fatal_severity(severity: u8) -> bool { severity >= 11 }`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Deadlock | `1205`, severity `13` | `SerializationFailure`, transient |
| Duplicate key | `2601`, severity `14` | `Integrity` |
| Sybase error 2762 | `2762`, severity `16` | `Operational`, message names `SET CHAINED OFF` |
| Login failure | `4002`, severity `14` | `Operational`, not transient |
| Informational | severity `10` | `is_fatal_severity` returns `false` |
| Cancel SQLSTATE | `57014` | `QueryCancelled`, transient |
| Broker timeout | `BrokerError` timeout | `PoolExhausted` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib errors:: --quiet
```

## Acceptance Criteria

- [ ] Every listed message number maps to its kind and transience flag.
- [ ] `sybase_error_to_py` reuses `vertebra._vertebra` classes.
- [ ] `cargo test --lib errors::` passes with all seven matrix rows.

[^mssql-errors]: `src/rs/vertebra-mssql/src/errors.rs` — Reference error kind enum and PyO3 exception mapper.
[^db-py-errors]: `src/rs/vertebra-db/src/py_errors.rs` — Canonical vertebra._vertebra exception resolution helpers.
[^core-broker]: `src/rs/vertebra-core/src/broker.rs` — BrokerError and ShmLeaseTable.
