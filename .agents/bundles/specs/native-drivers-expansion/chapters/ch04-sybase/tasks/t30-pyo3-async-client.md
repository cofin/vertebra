---
type: Task
id: "ch04-sybase:t30"
chapter_id: ch04-sybase
title: "Implement the PyO3 AsyncSybaseClient"
description: "Create py_async.rs exposing AsyncSybaseClient with the sync client's surface returning awaitables on the Sybase completion drainer."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t28"
  - "ch04-sybase:t29"
read_set:
  - "src/rs/vertebra-mssql/src/lib.rs:709-1220"
  - "src/rs/vertebra-sybase/src/py_sync.rs::build_client_config"
files:
  - src/rs/vertebra-sybase/src/py_async.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/py_async.rs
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
  - async
---

# Implement the PyO3 AsyncSybaseClient

## Objective & Scope Boundary

Expose the async client, reusing `build_client_config`. Add `mod py_async;` to `lib.rs`. [^mssql-lib] [^adr-006]

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/lib.rs:709-1220`
- `src/rs/vertebra-sybase/src/py_sync.rs::build_client_config`

## Contracts & Edge Cases

- `#[pyclass(name = "AsyncSybaseClient", module = "vertebra._sybase", frozen, immutable_type)] pub struct AsyncSybaseClient` (`immutable_type` required for `test_freethreaded_gil.py::_IMMUTABLE_PYCLASSES`) with the single-session sync constructor signature (omitting unused `pool_size`/`max_overflow` kwargs) and properties, reusing `build_client_config` and hoisted `LeaseSlot` from `vertebra-db`.
- Methods mirror `SyncSybaseClient`; I/O methods return awaitables from `spawn_rust_db_task_with_attr(..., SYBASE_COMPLETION_DRAINER_ATTR)`; `cursor(*, lazy_begin=False)` returns `AsyncSybaseCursor` synchronously.
- `cancel()` triggers the cancel state without awaiting.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Repr redaction | Password `"s3cr3t"` | Absent from `repr()` |
| Awaitable return | `fetch_rows("SELECT 1")` | Returns an awaitable without blocking |
| Sync cancel | `cancel()` | Returns `None` immediately |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib py_async:: --quiet
```

## Acceptance Criteria

- [ ] `AsyncSybaseClient` declares `frozen, immutable_type`, omits unused `pool_size`/`max_overflow` kwargs, and reuses `build_client_config`, hoisted `LeaseSlot`, and the shared runner.
- [ ] `cargo test --lib py_async::` passes with all three matrix rows.

[^mssql-lib]: `src/rs/vertebra-mssql/src/lib.rs` — Reference PyO3 clients, completion queue helper, and pymodule.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native PEP 249 cursors and connection-scoped leases.
