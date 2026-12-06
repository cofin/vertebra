---
type: Task
id: "ch04-sybase:t29"
chapter_id: ch04-sybase
title: "Implement the PyO3 SyncSybaseClient"
description: "Create py_sync.rs with the constructor-to-config builder and SyncSybaseClient exposing lifecycle, single-call queries, transactions, Arrow output, and diagnostics."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t25"
  - "ch04-sybase:t27"
  - "ch04-sybase:t28"
read_set:
  - "src/rs/vertebra-mssql/src/lib.rs:122-246"
  - "src/rs/vertebra-mssql/src/lib.rs:277-709"
  - "src/py/vertebra/_sqlite.pyi:168-199"
files:
  - src/rs/vertebra-sybase/src/py_sync.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/py_sync.rs
estimated_loc: 300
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
  - id: mssql-lib
    resource: src/rs/vertebra-mssql/src/lib.rs
    title: "Reference PyO3 clients, completion queue helper, and pymodule"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native PEP 249 cursors and connection-scoped leases"
tags:
  - sybase
  - rust
  - pyo3
  - client
---

# Implement the PyO3 SyncSybaseClient

## Objective & Scope Boundary

Expose the sync client. Add `mod py_sync;` to `lib.rs`. [^mssql-lib] [^adr-006]

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/lib.rs:122-246`
- `src/rs/vertebra-mssql/src/lib.rs:277-709`
- `src/py/vertebra/_sqlite.pyi:168-199`

## Contracts & Edge Cases

- `pub(crate) fn build_client_config(dsn, host, port, database, user, password, application_name, charset, packet_size, tls_mode, tls_profile, password_encryption, ca_pem, client_cert_pem, client_key_pem, server_name, connect_timeout_ms, query_timeout_ms, statement_cache_capacity) -> PyResult<SybaseClientConfig>`: keywords override DSN values, extract optional PEM bytes through `vertebra_db::py_bytes::copy_bytes_like` / `copy_contiguous_buffer` where accepting Python byte buffers, then call `validate()`. Omit unused `pool_size` and `max_overflow` kwargs because `SyncSybaseClient` is single-session (`SybaseBrokerBackend` owns pool sizing).
- `#[pyclass(name = "SyncSybaseClient", module = "vertebra._sybase", frozen, immutable_type)] pub struct SyncSybaseClient` (`immutable_type` required for `test_freethreaded_gil.py::_IMMUTABLE_PYCLASSES`) with signature `(dsn="sybase://127.0.0.1:5000/master", *, host=None, port=None, database=None, user=None, password=None, application_name=None, charset=None, packet_size=None, tls_mode=None, tls_profile=None, password_encryption=None, ca_pem=None, client_cert_pem=None, client_key_pem=None, server_name=None, connect_timeout_ms=None, query_timeout_ms=None, statement_cache_capacity=128)`.
- Read-only properties for every config field except `password`, plus `in_transaction` and `closed`; `__repr__` omits the password.
- Methods: `connect`, `ping`, `close`, `use_database`, `attach_lease(release)` / `release_lease` (via hoisted `LeaseSlot` from `vertebra-db`), `cursor(*, lazy_begin=False)`, `cancel`, `fetch_rows`, `fetch_dicts`, `fetch_value` (empty result raises `NotFoundError`), `execute_dml -> tuple[int, int | None]`, `execute`, `execute_many`, `begin(isolation_level=None)`, `commit`, `rollback`, `savepoint`, `rollback_to_savepoint`, `select_to_arrow`, `stream_arrow_batches(sql, parameters=None, batch_size=1024)` (streaming via `ShmArrowStreamWriter` and handed off through `construct_py_arrow_cursor`), `lease_stats`, `statement_cache_stats`.
- Every query method calls `SybaseClient::execute_statement` (or the streaming Arrow runner) through the hoisted `run_sync_with_completion_queue` from `vertebra-db`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Repr redaction | Password `"s3cr3t"` | Absent from `repr()` |
| Keyword precedence | DSN port `5000`, `port=5002` | `.port == 5002` |
| Invalid config | `packet_size=1000` | `InterfaceError` at construction |
| Empty `fetch_value` | Zero-row result | `NotFoundError` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib py_sync:: --quiet
```

## Acceptance Criteria

- [ ] `SyncSybaseClient` declares `frozen, immutable_type`, omits unused `pool_size`/`max_overflow` kwargs, reuses hoisted `vertebra-db` helpers, and delegates single-call methods to `SybaseClient::execute_statement`.
- [ ] `cargo test --lib py_sync::` passes with all four matrix rows.

[^mssql-lib]: `src/rs/vertebra-mssql/src/lib.rs` — Reference PyO3 clients, completion queue helper, and pymodule.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native PEP 249 cursors and connection-scoped leases.
