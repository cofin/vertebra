---
type: Task
id: "ch01-databricks:t04"
chapter_id: ch01-databricks
title: "Implement DatabricksError and exception mapping"
description: "Add DatabricksError with secret redaction mapped onto canonical vertebra._vertebra exception classes."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t03"
read_set:
  - "src/rs/vertebra-db/src/py_errors.rs:11-32"
  - "src/rs/vertebra-db/src/py_errors.rs:218-280"
  - "src/rs/vertebra-bigquery/src/errors.rs:1-75"
  - "src/rs/vertebra-databricks/src/lib.rs:1-30"
files:
  - src/rs/vertebra-databricks/src/errors.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/src/errors.rs
estimated_loc: 260
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: db-py-errors
    resource: src/rs/vertebra-db/src/py_errors.rs
    title: "DbPyExceptionTypes, resolve_db_exceptions, and instantiate_db_exc"
  - id: bigquery-errors
    resource: src/rs/vertebra-bigquery/src/errors.rs
    title: "Reference error attribute bridge"
tags:
  - databricks
  - errors
  - rust
---

# Implement DatabricksError and exception mapping

## Objective & Scope Boundary

Add `src/errors.rs` with `DatabricksError`, secret redaction, and mapping onto canonical `vertebra._vertebra` exception classes (`REQ-03`) [^db-py-errors] [^bigquery-errors].

Add `pub mod errors;` to `src/lib.rs`. Do not add token or HTTP code.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_errors.rs:11-32` — `DbPyExceptionTypes` fields, including `not_found`, `not_supported`, and `improper_configuration` [^db-py-errors].
- `src/rs/vertebra-db/src/py_errors.rs:218-280` — `resolve_db_exceptions` (line 218), `instantiate_db_exc` (line 226), and `instantiate_db_exc_str_vendor`.
- `src/rs/vertebra-bigquery/src/errors.rs:1-75` — Pattern for setting extra attributes on the exception instance [^bigquery-errors].
- `src/rs/vertebra-databricks/src/lib.rs:1-30` — Module declarations.

## Symbol & Signature Contracts

- `#[derive(Debug, thiserror::Error)] pub enum DatabricksError`:
  - `Auth(String)`
  - `Api { status: u16, error_code: Option<String>, message: String, sqlstate: Option<String>, statement_id: Option<String> }`
  - `Http(String)`
  - `Thrift { message: String, sqlstate: Option<String>, error_code: Option<i32> }`
  - `Cancelled(String)`, `Timeout(String)`, `InvalidArgument(String)`, `Codec(String)`, `Shm(String)`, `Closed`
- `pub fn sanitize_secret_text(input: &str) -> String`:
  - Replaces case-insensitive `Bearer <non-whitespace>` with `Bearer [REDACTED]`.
  - Redacts URL query values for `X-Amz-Signature`, `X-Amz-Security-Token`, `X-Amz-Credential`, `X-Goog-Signature`, `sig`, and `se`, keeping scheme, host, and path.
- `pub fn databricks_error_to_py(py: Python<'_>, err: DatabricksError) -> PyErr`:
  - Resolves classes with `resolve_db_exceptions(py)`.
  - Calls `instantiate_db_exc(py, ty, &sanitized, sqlstate, vendor_code, is_transient)`, with `vendor_code` from the Thrift `error_code` and `None` otherwise.
  - Sets `http_status: int | None`, `error_code: str | int | None`, and `statement_id: str | None` on the instance.

## Edge Cases & Error Semantics

| Variant / condition | Class | `is_transient` |
| --- | --- | --- |
| `Auth`, `Api` status `401`/`403` | `operational` | `false` |
| `Cancelled` (`sqlstate = "57014"`) | `query_cancelled` | `false` |
| `Timeout` (`sqlstate = "57014"`) | `operational` | `true` |
| `Http` | `connection_failure` | `true` |
| `Api` status `408`/`429`/`500`/`502`/`503`/`504` | `operational` | `true` |
| `Api`/`Thrift` sqlstate `42*`, or `Api` status `400`/`404` | `programming` | `false` |
| `Api`/`Thrift` sqlstate `22*`, or `Codec` | `data` | `false` |
| `Api`/`Thrift` sqlstate `23*` | `integrity` | `false` |
| `InvalidArgument`, `Closed` | `interface` | `false` |
| `Shm`, other `Api`, other `Thrift` | `database` | `false` |

- Sqlstate rules win over HTTP status rules when both apply.
- Every message passes through `sanitize_secret_text` before reaching Python.

## Public-Seam Test Blueprint

- `sanitize_secret_text` redacts `Bearer dapi1234`, `bearer xyz`, `X-Amz-Signature=...`, and `sig=...` and keeps host and path.
- `databricks_error_to_py` maps one value per table row to the expected class and sets `sqlstate`, `is_transient`, `http_status`, `error_code`, and `statement_id`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib errors:: --quiet
```

## Acceptance Criteria

- Every `DatabricksError` variant maps to a `DbPyExceptionTypes` class per the table.
- Python exception text never contains bearer tokens or URL signatures.
- `errors::` tests pass.

## Notes & Discoveries

- `vertebra-py/src/errors.rs` needs no change; every Databricks error fits the canonical `DatabaseError` tree.

[^db-py-errors]: `src/rs/vertebra-db/src/py_errors.rs` — Canonical exception resolver and helpers.
[^bigquery-errors]: `src/rs/vertebra-bigquery/src/errors.rs` — Reference error attribute bridge.
