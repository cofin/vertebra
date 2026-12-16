---
type: Task
id: "ch04:t11"
chapter_id: ch04-postgres-and-oracle
title: "Wire suspend_on_success on Oracle cursors and update _oracle.pyi stubs (#461)"
description: "Expose suspend_on_success on SyncOracleCursor.execute and AsyncOracleCursor.execute, update _oracle.pyi stubs for sessionless/priority/cursor APIs, and verify SQLSpec Oracle integration."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: integration_acceptance
depends_on:
  - "ch04:t10"
read_set:
  - "src/rs/vertebra-oracle/src/cursor/sync.rs:109-126"
  - "src/rs/vertebra-oracle/src/cursor/asynch.rs:142-160"
  - "src/rs/vertebra-oracle/src/cursor/mod.rs:238-248"
  - "src/rs/vertebra-oracle/src/cursor/reply.rs:221-248"
  - "src/rs/vertebra-oracle/src/cursor/reply.rs:492-526"
  - "src/py/vertebra/_oracle.pyi:137-230"
  - "src/py/vertebra/_oracle.pyi:350-420"
  - "src/py/vertebra/_oracle.pyi:601-630"
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py:908-930"
files:
  - src/rs/vertebra-oracle/src/cursor/sync.rs
  - src/rs/vertebra-oracle/src/cursor/asynch.rs
  - src/rs/vertebra-oracle/src/cursor/mod.rs
  - src/rs/vertebra-oracle/src/cursor/reply.rs
  - src/py/vertebra/_oracle.pyi
tests:
  - src/py/tests/unit/db/adapters/oracle/test_cursor.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py
estimated_loc: 120
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: ora-cursor-sync
    resource: repo:src/rs/vertebra-oracle/src/cursor/sync.rs::SyncOracleCursor.execute
    title: "SyncOracleCursor execute signature"
  - id: ora-cursor-async
    resource: repo:src/rs/vertebra-oracle/src/cursor/asynch.rs::AsyncOracleCursor.execute
    title: "AsyncOracleCursor execute signature"
  - id: sqlspec-ora-probe
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py::_execute_accepts_suspend_on_success
    title: "SQLSpec inspect.signature suspend_on_success probe"
tags:
  - oracle
  - cursor
  - stubs
  - sessionless
completed_at: 2026-12-16T02:04:31Z
blocked_reason: null
---

# Task ch04:t11 — Wire suspend_on_success on Oracle cursors and update _oracle.pyi stubs (#461)

## Objective & Scope Boundary

Complete GitHub issue `#461` by adding `suspend_on_success: bool = False` to `SyncOracleCursor.execute`[^ora-cursor-sync] and `AsyncOracleCursor.execute`[^ora-cursor-async] (so SQLSpec's `_execute_accepts_suspend_on_success` probe[^sqlspec-ora-probe] returns `True`), and updating `src/py/vertebra/_oracle.pyi` for all new client and cursor signatures.

## Bounded Read Manifest

- `src/rs/vertebra-oracle/src/cursor/sync.rs:109-126` (`SyncOracleCursor.execute`)
- `src/rs/vertebra-oracle/src/cursor/asynch.rs:142-160` (`AsyncOracleCursor.execute`)
- `src/rs/vertebra-oracle/src/cursor/mod.rs:238-248` (`CursorCore::prepare_execute`)
- `src/rs/vertebra-oracle/src/cursor/reply.rs:221-248` (`prepare_execute`) and `492-526` (`build_execute_command`)
- `src/py/vertebra/_oracle.pyi:137-230`, `350-420`, `601-630`
- `src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py:908-930`

## Contracts & Edge Cases

- Update `#[pyo3(signature = (sql, params = None, *, out_binds = None, suspend_on_success = false))]` and `text_signature` on both `SyncOracleCursor.execute` and `AsyncOracleCursor.execute` so `inspect.signature(cursor.execute).parameters` includes `suspend_on_success`.
- Thread `suspend_on_success: bool` through `CursorCore::prepare_execute` in `cursor/mod.rs` and `cursor/reply.rs` (via a `prepare_execute_with_suspend` helper or `PreparedExecute::with_suspend_on_success` method so existing `prepare_execute` callers in `client/py.rs`, `pool.rs`, and `cursor/tests.rs` stay unchanged), forwarding `suspend_on_success` into `WorkerCommand::Execute` (from `ch04:t10`) and rejecting `suspend_on_success=True` with `InterfaceError` on `SELECT` / `StatementKind::Query` cursors or incompatible statement forms.
- Update `src/py/vertebra/_oracle.pyi` (`SyncOracleClient`, `AsyncOracleClient`, `SyncOracleCursor`, `AsyncOracleCursor`) with `begin_sessionless_transaction`, `resume_sessionless_transaction`, `suspend_sessionless_transaction`, `set_transaction_priority`, and `suspend_on_success` so `make stubtest` (`mypy.stubtest vertebra._oracle`) passes.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/oracle/test_cursor.py` verifying `inspect.signature(cursor.execute)` exposes `suspend_on_success` and cursor `execute(..., suspend_on_success=True)` forwarding on both sync and async cursors.
- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py` verifying SQLSpec `OracleSyncDriver` and `OracleAsyncDriver` detect native `suspend_on_success` and `set_transaction_priority` on real `SyncOracleDriver` / `AsyncOracleDriver` objects (no `DialectNotSupportedError` on signature probes).

## Verification

```bash
make dev-ext EXT=oracle && uv run --no-sync python -m mypy.stubtest vertebra._oracle && uv run --no-sync ruff check src/py/vertebra/_oracle.pyi src/py/tests/unit/db/adapters/oracle/test_cursor.py src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/oracle/test_cursor.py src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py -q --tb=short
```

## Acceptance Criteria

- Issue `#461` criteria pass: end-to-end sessionless transaction and `TXN_PRIORITY` support across `vertebra._oracle`, `oracle/driver.py`, and SQLSpec `OracleSyncDriver`/`OracleAsyncDriver` passes `stubtest` and unit tests.

## Notes & Discoveries

- `SQLSpec`'s `OracleAsyncDriver.set_transaction_priority` inherits synchronous `_OracleDriverMixin.set_transaction_priority`, which calls `apply_oracle_transaction_priority(self.connection, priority)` (`src/py/vertebra/extensions/sqlspec/adapters/oracle/core.py:646`) without awaiting. Because `vertebra.db.adapters.oracle.driver.AsyncOracleDriver.set_transaction_priority` is `async def`, calling `sqlspec_async_driver.set_transaction_priority(...)` on `AsyncOracleDriver` yields an unawaited coroutine; recorded in `.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md`.
- Live Oracle 26ai server round-trips for `suspend_on_success=True`, sessionless begin/resume/suspend, and `TXN_PRIORITY` were not run in this environment (verified via offline unit tests, signature probes, Rust unit tests, and `mypy.stubtest`).
