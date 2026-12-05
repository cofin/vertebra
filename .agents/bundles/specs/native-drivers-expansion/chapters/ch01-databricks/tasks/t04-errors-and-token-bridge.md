---
type: Task
id: "ch01-databricks:t04"
chapter_id: ch01-databricks
title: "Implement error mapping and token callback bridge"
description: "Add DatabricksError with token redaction mapped to canonical vertebra._vertebra exceptions and the async-safe Python token callback bridge."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t03"
read_set:
  - "src/rs/vertebra-db/src/py_errors.rs:11-34"
  - "src/rs/vertebra-db/src/py_errors.rs:153-200"
  - "src/rs/vertebra-bigquery/src/errors.rs:1-75"
  - "src/rs/vertebra-databricks/src/lib.rs:1-30"
files:
  - src/rs/vertebra-databricks/src/errors.rs
  - src/rs/vertebra-databricks/src/token.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/src/errors.rs
  - src/rs/vertebra-databricks/src/token.rs
estimated_loc: 210
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: db-py-errors
    resource: src/rs/vertebra-db/src/py_errors.rs
    title: "Canonical exception resolver and instantiate_db_exc"
  - id: bigquery-errors
    resource: src/rs/vertebra-bigquery/src/errors.rs
    title: "Reference error attribute bridge"
tags:
  - databricks
  - errors
  - auth
  - rust
---

# Implement error mapping and token callback bridge

## Objective & Scope Boundary

Implement `DatabricksError` mapped to canonical `vertebra._vertebra` exception classes with secret redaction, plus `TokenSource` invoking static tokens or Python refresh callbacks safely from Tokio tasks (`REQ-03`, `REQ-13`).

Declare `pub mod errors;` and `pub mod token;` in `src/rs/vertebra-databricks/src/lib.rs`. Do not add HTTP client code yet.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_errors.rs:11-34` — `DbPyExceptionTypes` fields (`database`, `interface`, `data`, `operational`, `connection_failure`, `query_cancelled`, `integrity`, `programming`).
- `src/rs/vertebra-db/src/py_errors.rs:153-200` — `resolve_db_exceptions` and `instantiate_db_exc`.
- `src/rs/vertebra-bigquery/src/errors.rs:1-75` — Pattern for attaching optional Python exception attributes.
- `src/rs/vertebra-databricks/src/lib.rs:1-30` — Module registration declarations.

## Symbol & Signature Contracts

### `src/rs/vertebra-databricks/src/errors.rs`

- `#[derive(Debug, thiserror::Error)] pub enum DatabricksError`:
  - `Auth(String)`
  - `Api { status: u16, error_code: Option<String>, message: String, sqlstate: Option<String>, statement_id: Option<String> }`
  - `Http(String)`
  - `Thrift { message: String, sqlstate: Option<String>, error_code: Option<i32> }`
  - `Cancelled(String)`
  - `Timeout(String)`
  - `InvalidArgument(String)`
  - `Codec(String)`
  - `Shm(String)`
  - `Closed`
- `pub fn sanitize_secret_text(input: &str) -> String`:
  - Replaces any case-insensitive `Bearer <non-whitespace>` substring with `Bearer [REDACTED]`.
  - Redacts query parameter values for `X-Amz-Signature`, `X-Amz-Security-Token`, `X-Amz-Credential`, `X-Goog-Signature`, `sig`, and `se` in URLs while preserving host and path.
- `pub fn databricks_error_to_py(py: Python<'_>, err: DatabricksError) -> PyErr`:
  - Resolves canonical classes via `resolve_db_exceptions(py)`.
  - Uses `instantiate_db_exc(py, ty, &sanitized_message, sqlstate.as_deref(), vendor_code, is_transient)`.
  - Attaches `http_status: int | None`, `error_code: str | int | None`, and `statement_id: str | None` on the exception instance.

### `src/rs/vertebra-databricks/src/token.rs`

- `#[derive(Clone)] pub enum TokenSource`:
  - `Static(Arc<str>)`
  - `Callback(Arc<Py<PyAny>>)`
- `impl TokenSource`:
  - `pub fn from_static(token: String) -> Result<Self, DatabricksError>` (rejects empty or whitespace-only tokens).
  - `pub fn from_py_callback(callback: Py<PyAny>) -> Self`
  - `pub fn is_refreshable(&self) -> bool` (`true` for `Callback`, `false` for `Static`).
  - `pub async fn get_token(&self, force_refresh: bool) -> Result<String, DatabricksError>`:
    - For `Static`, returns trimmed token (even if `force_refresh` is `true`, caller checks `is_refreshable()` before retrying `401`).
    - For `Callback`, clones `Arc<Py<PyAny>>` and runs `tokio::task::spawn_blocking`, attaches Python via `Python::attach`, invokes `callback.call1(py, (force_refresh,))`, extracts `String`, rejects empty tokens with `DatabricksError::Auth`, and converts Python exceptions to `DatabricksError::Auth(sanitize_secret_text(&err.to_string()))`.
    - Also includes a `#[cfg(test)]` `Custom(Arc<dyn Fn(bool) -> Result<String, DatabricksError> + Send + Sync>)` variant or constructor helper for pure-Rust loopback HTTP tests.

## Edge Cases & Error Semantics

- Exception class mapping rules:
  - `Auth` -> `types.operational` (`is_transient = false`).
  - `Cancelled` -> `types.query_cancelled` (`sqlstate = Some("57014")`, `is_transient = false`).
  - `Timeout` -> `types.operational` (`sqlstate = Some("57014")`, `is_transient = true`).
  - `Http` -> `types.connection_failure` (`is_transient = true`).
  - `Api` with status `429 | 500 | 502 | 503 | 504 | 408` -> `types.operational` (`is_transient = true`).
  - `Api` with status `401 | 403` -> `types.operational` (`is_transient = false`).
  - `Api` or `Thrift` with `sqlstate` prefix `"42"` or HTTP `400 | 404` -> `types.programming` (`is_transient = false`).
  - `Api` or `Thrift` with `sqlstate` prefix `"22"` or `Codec` -> `types.data` (`is_transient = false`).
  - `Api` or `Thrift` with `sqlstate` prefix `"23"` -> `types.integrity` (`is_transient = false`).
  - `InvalidArgument` | `Closed` -> `types.interface` (`is_transient = false`).
  - `Shm` | other `Api` | other `Thrift` -> `types.database` (`is_transient = false`).
- Reject bearer tokens containing `\r` or `\n` inside `TokenSource::get_token` to prevent HTTP header injection.
- Never include raw token values in `Debug` output for `TokenSource` (implement manual `std::fmt::Debug` printing `"TokenSource::Static([REDACTED])"`).

## Public-Seam Test Blueprint

- Unit tests in `src/errors.rs`:
  - `sanitize_secret_text` redacts `Bearer dapi1234`, lowercase `bearer xyz`, `X-Amz-Signature=...`, and `sig=...` while preserving scheme, host, and path.
  - `databricks_error_to_py` maps every variant and SQLSTATE class (`42`, `22`, `23`, `57014`) to the expected canonical class and sets `http_status`, `error_code`, `statement_id`, and `is_transient`.
- Unit tests in `src/token.rs`:
  - `Static` rejects blank tokens and tokens with `\r` or `\n`, and hides value in `Debug`.
  - `Callback` invokes a Python lambda with `force_refresh = false` and `force_refresh = true` from a Tokio runtime without deadlocking, rejects empty strings, and maps Python `RuntimeError` to `DatabricksError::Auth`.

## Verification

Run the inline unit tests for `errors` and `token` with `cargo test`.

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib --quiet
```

## Acceptance Criteria

- `errors.rs` maps all `DatabricksError` variants onto canonical `DbPyExceptionTypes` classes and sanitizes bearer tokens and presigned signatures.
- `token.rs` executes Python callbacks inside `spawn_blocking` via `Python::attach` and blocks CRLF header injection.
- All unit tests pass under `cargo test -p vertebra-databricks --lib`.

## Notes & Discoveries

- No changes to `vertebra-py/src/errors.rs` are required because all Databricks errors fit the canonical `DatabaseError` subclass tree.

[^db-py-errors]: `src/rs/vertebra-db/src/py_errors.rs` — Canonical exception resolver and helpers.
[^bigquery-errors]: `src/rs/vertebra-bigquery/src/errors.rs` — Reference error attribute bridge.
