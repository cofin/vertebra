---
type: Task
id: "ch03:t07"
chapter_id: ch03-sqlspec-data-plane
title: "Expose direct wire encoding, raw JSON mode, and fetch_structs on Postgres sync and async Rust clients"
description: "Add fetch_json_bytes, fetch_msgpack_bytes, fetch_raw_json_value, fetch_structs, and json_decode_mode support on SyncPostgresClient and AsyncPostgresClient using py.detach, RawBytesCapsule, and crate::wire_encode."
worksheet_format: full
status: stable
state: pending
priority: P0
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t06"
read_set:
  - "src/rs/vertebra-postgres/src/sync_client.rs:220-380"
  - "src/rs/vertebra-postgres/src/async_client.rs:220-380"
  - "src/rs/vertebra-postgres/src/wire_encode.rs:1-120"
  - "src/py/tests/unit/db/adapters/postgres/test_single_call.py:1-120"
files:
  - src/rs/vertebra-postgres/src/sync_client.rs
  - src/rs/vertebra-postgres/src/async_client.rs
tests:
  - src/py/tests/unit/db/adapters/postgres/test_single_call.py
estimated_loc: 205
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: pg-sync-client
    resource: "repo:src/rs/vertebra-postgres/src/sync_client.rs::SyncPostgresClient"
    title: "Synchronous PostgreSQL PyO3 client"
  - id: pg-async-client
    resource: "repo:src/rs/vertebra-postgres/src/async_client.rs::AsyncPostgresClient"
    title: "Asynchronous PostgreSQL PyO3 client"
tags:
  - rust
  - postgres
  - pyo3
  - wire-encode
  - structs
---

# Task ch03:t07: Expose direct wire encoding, raw JSON mode, and `fetch_structs` on Postgres sync and async Rust clients

## Objective & Scope Boundary

Wire `vertebra-postgres` sync and async Rust clients to stream wire `QueryResult` rows directly into `RawJsonResponse` / `RawMsgPackResponse` under `py.detach` (or on Tokio workers for async) via `RawBytesCapsule`, add `json_decode_mode="decode" | "raw"` on single-call query methods, and add direct `fetch_structs` hydration using `crate::cursor::rows_to_python_structs`[^pg-sync-client][^pg-async-client].

In scope:
- Adding `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs`, and optional `json_decode_mode="decode"` keyword parameter to `execute_with_description` / `execute_tuples` on `SyncPostgresClient` and `AsyncPostgresClient` importing `crate::wire_encode::{encode_pg_result, extract_raw_json_value}` directly (declared in `lib.rs` in `ch03:t06`).
- Unit tests in `src/py/tests/unit/db/adapters/postgres/test_single_call.py` verifying client method signatures, `json_decode_mode` validation, and execution paths.

Out of scope:
- Pool delegation (`SyncPostgresPool` / `AsyncPostgresPool`) and `_postgres.pyi` stub updates (owned by `ch03:t08`).
- High-level Python `SyncPostgreSQLDriver` / `AsyncPostgreSQLDriver` methods (owned by `ch03:t09`).

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/sync_client.rs:220-380`: `execute_with_description`, `execute_tuples`, `execute_dml`, and `py.detach` execution pattern.
- `src/rs/vertebra-postgres/src/async_client.rs:220-380`: async single-call Tokio handoff (`CompletionDrainer` / `PyFuture`).
- `src/rs/vertebra-postgres/src/wire_encode.rs:1-120`: `encode_pg_result` and `extract_raw_json_value` from `ch03:t06`.
- `src/py/tests/unit/db/adapters/postgres/test_single_call.py:1-120`: single-call Postgres unit tests.

## Symbol & Signature Contracts

### `src/rs/vertebra-postgres/src/sync_client.rs` (`SyncPostgresClient`)

1. Add optional keyword argument `json_decode_mode: Option<&str> = None` on `execute_with_description(sql, params=None, *, json_decode_mode="decode")` and `execute_tuples(sql, params=None, *, json_decode_mode="decode")`, routing through `JsonDecodeMode::parse` and `rows_to_python_tuples_with_mode`.
2. Add four methods on `SyncPostgresClient`:
   - `#[pyo3(signature = (sql, params=None, *, status=200))] fn fetch_json_bytes<'py>(&self, py: Python<'py>, sql: &str, params: Option<&Bound<'py, PyAny>>, status: u16) -> PyResult<Bound<'py, PyAny>>`
     - Convert Python bind parameters under the GIL, run query execution and `encode_pg_result(&result, WireOutputFormat::JsonBytes)` together inside `py.detach`, then wrap the resulting `Vec<u8>` via `vertebra_db::py_async::vec_to_raw_response(py, buf, WireOutputFormat::JsonBytes, status)`.
   - `#[pyo3(signature = (sql, params=None, *, status=200))] fn fetch_msgpack_bytes<'py>(&self, py: Python<'py>, sql: &str, params: Option<&Bound<'py, PyAny>>, status: u16) -> PyResult<Bound<'py, PyAny>>`
     - Same GIL-detached execution and encoding with `WireOutputFormat::MsgPackBytes`.
   - `#[pyo3(signature = (sql, params=None, *, status=200))] fn fetch_raw_json_value<'py>(&self, py: Python<'py>, sql: &str, params: Option<&Bound<'py, PyAny>>, status: u16) -> PyResult<Option<Bound<'py, PyAny>>>`
     - Run query and `extract_raw_json_value(&result)` inside `py.detach`; return `Ok(None)` when 0 rows, or `Ok(Some(vec_to_raw_response(py, bytes, WireOutputFormat::JsonBytes, status)?))`.
   - `#[pyo3(signature = (sql, params, schema_type, *, json_decode_mode="decode"))] fn fetch_structs<'py>(&self, py: Python<'py>, sql: &str, params: Option<&Bound<'py, PyAny>>, schema_type: &Bound<'py, PyAny>, json_decode_mode: Option<&str>) -> PyResult<Bound<'py, PyList>>`
     - Parse `JsonDecodeMode`, execute query under `py.detach`, and call `rows_to_python_structs(py, &result, schema_type, mode)`.

### `src/rs/vertebra-postgres/src/async_client.rs` (`AsyncPostgresClient`)

Mirror all five contracts asynchronously:
- `execute_with_description(sql, params=None, *, json_decode_mode="decode")`
- `execute_tuples(sql, params=None, *, json_decode_mode="decode")`
- `fetch_json_bytes(sql, params=None, *, status=200)` (encodes `Vec<u8>` on the Tokio worker task before pushing completion, then converts `Vec<u8>` via `vec_to_raw_response` on the Python loop callback)
- `fetch_msgpack_bytes(sql, params=None, *, status=200)`
- `fetch_raw_json_value(sql, params=None, *, status=200)`
- `fetch_structs(sql, params, schema_type, *, json_decode_mode="decode")` (clones `Py<PyAny>` handle for `schema_type`, runs query on Tokio, hydrates on completion callback via `rows_to_python_structs`)

## Edge Cases & Error Semantics

- **Invalid `json_decode_mode`**: Reject values other than `"decode"` or `"raw"` with `ValueError` synchronously before acquiring a connection or scheduling Tokio work.
- **Invalid HTTP `status`**: Validate `100 <= status <= 599` before executing the query so invalid calls fail without hitting PostgreSQL.
- **GIL release**: Both SQL network I/O and `encode_pg_result` execute outside the GIL (`py.detach` for sync, Tokio task for async).
- **Encoding error (such as `NaN` float in JSON mode)**: Map `Err(msg)` from `encode_pg_result` into `PyValueError` without leaking resources.

## Public-Seam Test Blueprint

- `src/py/tests/unit/db/adapters/postgres/test_single_call.py`:
  - Verify `SyncPostgresClient` and `AsyncPostgresClient` expose `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, and `fetch_structs`, and reject invalid `json_decode_mode="invalid"` and `status=99` with `ValueError`.
  - Verify `execute_with_description` and `execute_tuples` accept `json_decode_mode="raw"` without signature errors.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres -q
make dev-ext EXT=postgres
uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_single_call.py -q --tb=short
```

## Acceptance Criteria

- [ ] `SyncPostgresClient` and `AsyncPostgresClient` expose `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs`, and `json_decode_mode` on single-call query methods.
- [ ] Sync and async wire encoding runs outside the GIL and returns zero-copy `RawJsonResponse` / `RawMsgPackResponse` via `RawBytesCapsule`.
- [ ] `cargo clippy -D warnings`, `cargo test -p vertebra-postgres`, and `test_single_call.py` pass.

## Notes & Discoveries

- Ensure `AsyncPostgresClient` holds `schema_type.clone().unbind()` inside the completion callback closure so `schema_type` stays alive while the Tokio query is in flight.
