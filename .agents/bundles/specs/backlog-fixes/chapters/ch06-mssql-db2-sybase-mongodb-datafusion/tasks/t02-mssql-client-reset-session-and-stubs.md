---
type: Task
id: "ch06:t02"
chapter_id: ch06-mssql-db2-sybase-mongodb-datafusion
title: "MSSQL Rust client reset_session() hook and _mssql.pyi stubs (#473)"
description: "Arm TDS RESETCONNECTION on pooled session reuse, expose reset_session() on MssqlClient and PyO3 SyncMSSQLClient/AsyncMSSQLClient, and update _mssql.pyi for reset_session() and nextset()."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t01"
read_set:
  - "src/rs/vertebra-mssql/src/client.rs:86-165"
  - "src/rs/vertebra-mssql/src/py_client.rs:495-545"
  - "src/rs/vertebra-mssql/src/py_client.rs:935-985"
  - "src/py/vertebra/_mssql.pyi:95-150"
  - "src/py/vertebra/_mssql.pyi:218-273"
files:
  - src/rs/vertebra-mssql/src/client.rs
  - src/rs/vertebra-mssql/src/py_client.rs
  - src/py/vertebra/_mssql.pyi
tests:
  - src/py/tests/unit/db/adapters/mssql/test_driver.py
estimated_loc: 150
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b663cba5b
sources:
  - id: mssql-transport
    resource: "repo:src/rs/vertebra-mssql/src/transport.rs::MssqlSession"
    title: "MSSQL TDS 7.4 session transport"
  - id: mssql-cursor
    resource: "repo:src/rs/vertebra-mssql/src/cursor.rs::SyncMSSQLCursor"
    title: "MSSQL sync and async PEP 249 cursors"
tags:
  - mssql
  - tds
  - pyo3
  - stubs
completed_at: 2026-12-16T19:13:38Z
blocked_reason: null
---

# Task ch06:t02 — MSSQL Rust client reset_session() hook and _mssql.pyi stubs (#473)

## Objective & Scope Boundary

Wire `MssqlSession::mark_reset_pending()` into `MssqlClient::reset_session()`, expose `reset_session()` on `SyncMSSQLClient` and `AsyncMSSQLClient`, and declare `reset_session()` and `nextset()` in `src/py/vertebra/_mssql.pyi`[^mssql-transport][^mssql-cursor]. Completes the Rust/FFI surface of GitHub issue `#473`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/client.rs:86-165` (`MssqlClient::with_session`, `close`)
- `src/rs/vertebra-mssql/src/py_client.rs:495-545` (`SyncMSSQLClient` methods)
- `src/rs/vertebra-mssql/src/py_client.rs:935-985` (`AsyncMSSQLClient` methods)
- `src/py/vertebra/_mssql.pyi:95-150` (`SyncMSSQLClient` and `SyncMSSQLCursor` stubs)
- `src/py/vertebra/_mssql.pyi:218-273` (`AsyncMSSQLClient` and `AsyncMSSQLCursor` stubs)

## Contracts & Edge Cases

- In `src/rs/vertebra-mssql/src/client.rs`:
  - Track `reset_pending: AtomicBool` on `MssqlClient`. Add `pub async fn reset_session(&self) -> Result<(), MssqlError>` which ensures the client is open, clears `in_transaction` if not in an active session, and calls `sess.mark_reset_pending()` if an active `MssqlSession` is held (or sets `reset_pending` if disconnected/deferred).
  - In `with_session`, when reusing an existing non-broken session while `reset_pending` is `true`, call `sess.mark_reset_pending()` and clear `reset_pending` so the outgoing TDS packet carries `RESETCONNECTION` (`0x08`).
- In `src/rs/vertebra-mssql/src/py_client.rs`:
  - Expose `fn reset_session(&self, py: Python<'_>) -> PyResult<()>` on `SyncMSSQLClient` and `fn reset_session(&self, py: Python<'_>) -> PyResult<TaskAwaitable>` on `AsyncMSSQLClient`.
- In `src/py/vertebra/_mssql.pyi`:
  - Add `def reset_session(self) -> None: ...` on `SyncMSSQLClient` and `def reset_session(self) -> Awaitable[None]: ...` on `AsyncMSSQLClient`.
  - Add `def nextset(self) -> bool: ...` on `SyncMSSQLCursor` and `def nextset(self) -> Awaitable[bool]: ...` on `AsyncMSSQLCursor`.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/mssql/test_driver.py` with `@pytest.mark.parametrize("mode", ["sync", "async"])` loopback TDS tests verifying `client.reset_session()` causes the subsequent query packet observed by `_LoopbackTdsServer` to have TDS header `status & 0x08 == 0x08` while later packets without `reset_session()` clear the `0x08` bit.

## Verification

```bash
make dev-ext EXT=mssql && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mssql && uv run --no-sync mypy src/py/vertebra/_mssql.pyi src/py/tests/unit/db/adapters/mssql/test_driver.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/mssql/test_driver.py -q --tb=short
```

## Acceptance Criteria

- `SyncMSSQLClient.reset_session()` and `AsyncMSSQLClient.reset_session()` arm the TDS `0x08` `RESETCONNECTION` flag on the next wire request.
- `make stubtest` / `mypy` accept `src/py/vertebra/_mssql.pyi` with `reset_session` and `nextset`.
- Loopback wire tests in `test_driver.py` pass for both sync and async modes.
