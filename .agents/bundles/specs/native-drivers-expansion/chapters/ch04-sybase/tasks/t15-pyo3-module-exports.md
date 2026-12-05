---
type: Task
id: "ch04-sybase:t15"
chapter_id: ch04-sybase
title: "Implement vertebra._sybase PyO3 module (gil_used = false)"
description: "Create lib.rs wiring all crate modules, PySyncSybaseClient, PyAsyncSybaseClient, single-call query methods, Arrow ShmCapsule handoff, and free-threaded pymodule."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t13"
  - "ch04-sybase:t14"
read_set:
  - "src/rs/vertebra-mssql/src/lib.rs:44-68"
  - "src/rs/vertebra-mssql/src/lib.rs:1160-1241"
  - "src/py/vertebra/_sqlite.pyi:168-199"
files:
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/lib.rs
estimated_loc: 250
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
  - id: mssql-lib
    resource: src/rs/vertebra-mssql/src/lib.rs
    title: "Reference gil_used=false pymodule and SyncCompletionQueue helper"
  - id: sqlite-pyi
    resource: src/py/vertebra/_sqlite.pyi
    title: "Reference single-call fetch_rows/fetch_dicts/fetch_value/execute_dml signatures"
tags:
  - sybase
  - rust
  - pyo3
  - free-threaded
---

# Implement `vertebra._sybase` PyO3 module (`gil_used = false`)

## Objective & Scope Boundary

Implement `src/rs/vertebra-sybase/src/lib.rs` declaring the crate module tree and the `#[pymodule(gil_used = false)] pub fn _sybase` extension with `SyncSybaseClient` and `AsyncSybaseClient`. Include inline `#[cfg(test)] mod tests`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/lib.rs:44-68`
- `src/rs/vertebra-mssql/src/lib.rs:1160-1241`
- `src/py/vertebra/_sqlite.pyi:168-199`

## Contracts & Edge Cases

- Public modules: `arrow_export`, `broker`, `client`, `codecs`, `config`, `cursor`, `errors`, `params`, `tds`, `transport`.
- Constants:
  - `pub const SYBASE_COMPLETION_DRAINER_ATTR: &str = "_vertebra_sybase_completion_drainer";`
  - `pub use vertebra_db::py_broker::FREE_THREADED;`
- `pub(crate) fn run_sync_with_completion_queue<F, T>(py: Python<'_>, fut: F) -> T`: detach GIL via `py.detach`, spawn on `db_runtime_handle()`, and wait via `SyncCompletionQueue`.
- `PySyncSybaseClient` (`#[pyclass(name = "SyncSybaseClient", module = "vertebra._sybase", frozen)]`) and `PyAsyncSybaseClient` (`#[pyclass(name = "AsyncSybaseClient", module = "vertebra._sybase", frozen)]`):
  - Constructor signature: `(dsn="sybase://127.0.0.1:5000/master", *, host=None, port=None, database=None, user=None, password=None, application_name=None, charset=None, packet_size=None, tls_mode=None, tls_profile=None, password_encryption=None, ca_pem=None, client_cert_pem=None, client_key_pem=None, server_name=None, connect_timeout_ms=None, query_timeout_ms=None, pool_size=5, max_overflow=10, statement_cache_capacity=128)`.
  - Read-only properties: `dsn`, `host`, `port`, `database`, `user`, `application_name`, `charset`, `packet_size`, `tls_mode`, `tls_profile`, `password_encryption`, `pool_size`, `max_overflow`, `statement_cache_capacity`, `in_transaction`, `closed`.
  - `__repr__` redacts password.
  - Lifecycle: `connect()`, `ping() -> bool`, `close()`, `use_database(database: str)`, `attach_lease(release: Callable[[], None])`, `release_lease()`, `cursor(*, lazy_begin: bool = False)`, `cancel()`.
  - Single-call methods sharing `SybaseClient::execute_statement` (per ADR-006):
    - `fetch_rows(sql, params=None) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]` (`([], ())` when no columns)
    - `fetch_dicts(sql, params=None) -> list[dict[str, Any]]`
    - `fetch_value(sql, params=None) -> Any` (raises canonical `NotFoundError` when empty)
    - `execute_dml(sql, params=None) -> tuple[int, int | None]`
  - Standard helpers: `execute(sql, parameters=None) -> int`, `execute_many(sql, parameter_sets) -> int`, `begin(isolation_level=None)`, `commit()`, `rollback()`, `savepoint(name)`, `rollback_to_savepoint(name)`.
  - Arrow IPC: `select_to_arrow(sql, parameters=None) -> ArrowCursor` and `stream_arrow_batches(sql, parameters=None, batch_size=1024) -> list[ArrowCursor]` via `construct_py_arrow_cursor` (`vertebra.ShmCapsule`).
  - Diagnostics: `lease_stats() -> dict[str, int]`, `statement_cache_stats() -> dict[str, int] | None`.
- Module functions & globals in `#[pymodule(gil_used = false)] pub fn _sybase`:
  - `__version__`, `FREE_THREADED`, `GIL_USED` (`false`)
  - `broker_engine_capsule()` -> `PyCapsule` wrapping `SybaseBrokerBackend::new_capsule_backend()`
  - `rewrite_sybase_placeholders(sql: &str) -> (String, usize)`
  - Classes: `SyncSybaseClient`, `AsyncSybaseClient`, `SyncSybaseCursor`, `AsyncSybaseCursor`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Drainer attribute uniqueness | `SYBASE_COMPLETION_DRAINER_ATTR` | Equals `"_vertebra_sybase_completion_drainer"` |
| Client repr redaction | Password `"s3cr3t"` | `"s3cr3t"` absent from `__repr__` |
| Keyword override precedence | DSN port `5000`, `port=5002` | Client `.port == 5002` |
| Single-call empty value | `fetch_value` helper on 0-row result | Returns `SybaseError::not_found` |

## Verification

Check Rust 2024 formatting, compile the crate, and run all inline unit tests (`t01` already registered `"vertebra-sybase"` in `src/rs/Cargo.toml`).

```bash
rustfmt --edition 2024 --check src/rs/vertebra-sybase/src/lib.rs
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib --locked --quiet
```

## Acceptance Criteria

- [ ] `#[pymodule(gil_used = false)]` sets `GIL_USED = false` and uses a unique completion drainer attribute.
- [ ] Single-call methods (`fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`) delegate to `SybaseClient::execute_statement`.
- [ ] Arrow outputs construct canonical `ArrowCursor` instances via `construct_py_arrow_cursor`.
- [ ] All constructor overrides validate config before returning the client.
