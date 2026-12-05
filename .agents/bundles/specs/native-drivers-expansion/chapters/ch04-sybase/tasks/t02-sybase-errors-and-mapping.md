---
type: Task
id: "ch04-sybase:t02"
chapter_id: ch04-sybase
title: "Implement SybaseError classification and PyO3 exception mapping"
description: "Create errors.rs mapping SAP ASE TDS_EED messages, SQLSTATE values, transport failures, and broker errors to canonical vertebra._vertebra exception classes."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t01"
read_set:
  - "src/rs/vertebra-mssql/src/errors.rs:1-120"
  - "src/rs/vertebra-db/src/py_errors.rs:1-90"
files:
  - src/rs/vertebra-sybase/src/errors.rs
tests:
  - src/rs/vertebra-sybase/src/errors.rs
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
    title: "Reference error kind enum and PyO3 exception mapper"
  - id: db-py-errors
    resource: src/rs/vertebra-db/src/py_errors.rs
    title: "Canonical vertebra._vertebra exception resolution helper"
tags:
  - sybase
  - rust
  - errors
  - pyo3
---

# Implement `SybaseError` classification and PyO3 exception mapping

## Objective & Scope Boundary

Implement `src/rs/vertebra-sybase/src/errors.rs` with structured SAP ASE error classification and runtime exception conversion into `vertebra._vertebra` classes. Include inline `#[cfg(test)] mod tests`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/errors.rs:1-120`
- `src/rs/vertebra-db/src/py_errors.rs:1-90`

## Contracts & Edge Cases

- `pub enum SybaseErrorKind`: `Database`, `Interface`, `Data`, `NotFound`, `Operational`, `ConnectionFailure`, `PoolExhausted`, `QueryCancelled`, `SerializationFailure`, `Integrity`, `Internal`, `Programming`, `NotSupported`.
- `pub struct SybaseError` (`#[derive(Clone, Debug, thiserror::Error)]`): fields `kind`, `message`, `sqlstate: Option<String>`, `vendor_code: Option<i64>`, `is_transient: bool`, `severity_class: Option<u8>`, `error_state: Option<u8>`.
- Constructors: `new`, `config`, `protocol`, `programming`, `data`, `not_found`, `cancelled`, `pool_exhausted`, `auth`, `connection_failure`, `not_supported`, and `from_ase_message(msgno: i32, severity: u8, state: u8, sqlstate: Option<&str>, message: impl Into<String>) -> Self`.
- `from_ase_message` classification rules:
  - `18456`, `4002` (login failed): `Operational`, `is_transient = false`.
  - `2601`, `2627`, `515`, `546`, `547`: `Integrity`.
  - `1205` (deadlock): `SerializationFailure`, `is_transient = true`.
  - `2762` (DDL inside multi-statement transaction): `Operational`, message suffix noting autocommit (`SET CHAINED OFF`).
  - `102`, `156`, `207`, `208`, `2812`: `Programming`.
  - `220`, `241`, `242`, `245`, `247`, `257`, `8115`: `Data`.
  - SQLSTATE `57014`: `QueryCancelled`, `is_transient = true`.
  - Fallback SQLSTATE class: `08` -> `ConnectionFailure`, `22` -> `Data`, `23` -> `Integrity`, `40` -> `SerializationFailure`, `42` -> `Programming`, `0A` -> `NotSupported`, `severity >= 20` -> `ConnectionFailure`, otherwise `Operational`.
- Implement `From<TransportError>`, `From<BrokerError>`, and `From<std::io::Error>` for `SybaseError`.
- `pub fn sybase_error_to_py(py: Python<'_>, err: SybaseError) -> PyErr` resolves canonical types via `resolve_db_exceptions` and builds instances via `instantiate_db_exc` carrying `.sqlstate`, `.vendor_code`, and `.is_transient`.
- Severity `<= 10` informational helper: `pub const fn is_fatal_severity(severity: u8) -> bool { severity >= 11 }`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Deadlock code | `msgno = 1205`, `severity = 13` | `SerializationFailure`, `is_transient = true` |
| Duplicate key | `msgno = 2601`, `severity = 14` | `Integrity`, `is_transient = false` |
| Error 2762 DDL | `msgno = 2762`, `severity = 16` | `Operational`, message mentions `SET CHAINED OFF` |
| Login failure | `msgno = 4002`, `severity = 14` | `Operational`, `is_transient = false` |
| Info message | `severity = 10` | `is_fatal_severity(10) == false` |
| Cancel SQLSTATE | `sqlstate = Some("57014")` | `QueryCancelled`, `is_transient = true` |
| Broker exhaustion | `BrokerError` timeout variant | `PoolExhausted` |

## Verification

Check Rust 2024 formatting now. Compiled unit tests run in `t15` after workspace registration.

```bash
rustfmt --edition 2024 --check src/rs/vertebra-sybase/src/errors.rs
```

## Acceptance Criteria

- [ ] Every ASE error code listed in the contract maps to its exact `SybaseErrorKind` and transience flag.
- [ ] `sybase_error_to_py` resolves classes from `vertebra._vertebra` without defining duplicate exception classes.
- [ ] Inline `#[cfg(test)] mod tests` covers all seven matrix rows.
- [ ] `rustfmt --edition 2024 --check` exits `0`.
