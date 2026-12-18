---
type: Task
id: "ch04:t08"
chapter_id: ch04-postgres-and-oracle
title: "Fix Oracle session ordering, out-binds, release rollback, and cancel flag (#459)"
description: "Apply ECID and session attributes in deterministic order before callbacks/queries, capture returning/out_binds consistently, roll back dirty pooled sessions on close/release, and reset OracleBreakHandle flags cleanly."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-oracle/src/client/worker.rs:436-542"
  - "src/rs/vertebra-oracle/src/client/worker.rs:1147-1205"
  - "src/rs/vertebra-oracle/src/client/worker.rs:1656-1701"
  - "src/rs/vertebra-oracle/src/pool.rs:294-378"
  - "src/rs/vertebra-oracle/src/pool.rs:504-572"
  - "src/py/vertebra/db/adapters/oracle/driver.py:583-598"
  - "src/py/vertebra/db/adapters/oracle/driver.py:789-803"
  - "src/py/vertebra/db/adapters/oracle/driver.py:1136-1166"
  - "src/py/tests/unit/db/adapters/oracle/test_driver.py:1259-1335"
files:
  - src/rs/vertebra-oracle/src/client/worker.rs
  - src/rs/vertebra-oracle/src/pool.rs
  - src/py/vertebra/db/adapters/oracle/driver.py
tests:
  - src/py/tests/unit/db/adapters/oracle/test_driver.py
estimated_loc: 170
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: ora-worker
    resource: repo:src/rs/vertebra-oracle/src/client/worker.rs::WorkerSession.ensure_connected_and_flush_attrs
    title: "Oracle worker session attribute flush, out-binds, and break handle"
  - id: ora-pool
    resource: repo:src/rs/vertebra-oracle/src/pool.rs::OraclePoolCore.release_sync
    title: "Oracle pool checkout ordering and release reset"
  - id: ora-driver
    resource: repo:src/py/vertebra/db/adapters/oracle/driver.py::SyncOracleDriver.close
    title: "Oracle driver session callback, out_binds, and pooled close"
tags:
  - oracle
  - driver
  - session
  - out-binds
completed_at: 2026-12-16T01:37:33Z
blocked_reason: null
---

# Task ch04:t08 — Fix Oracle session ordering, out-binds, release rollback, and cancel flag (#459)

## Objective & Scope Boundary

Resolve the four Oracle driver/pool defects in GitHub issue `#459` across `worker.rs`[^ora-worker], `pool.rs`[^ora-pool], and `driver.py`[^ora-driver]: deterministic session attribute / callback ordering (including `ecid`), `out_binds` ordering/capture, dirty-session rollback before pool release/close, and `OracleBreakHandle` cancel flag cleanup.

## Bounded Read Manifest

- `src/rs/vertebra-oracle/src/client/worker.rs:436-542` (`ensure_connected_and_flush_attrs`, `ResetIfDirty`)
- `src/rs/vertebra-oracle/src/client/worker.rs:1147-1205` (`out_bind_data` extraction)
- `src/rs/vertebra-oracle/src/client/worker.rs:1656-1701` (`dispatch_sync` / `OracleBreakHandle` close handling)
- `src/rs/vertebra-oracle/src/pool.rs:294-378` (`finalize_checkout`) and `504-572` (`release_sync`)
- `src/py/vertebra/db/adapters/oracle/driver.py:583-598`, `789-803`, `1136-1166`, `1557-1571`
- `src/py/tests/unit/db/adapters/oracle/test_driver.py:1259-1335`

## Contracts & Edge Cases

- **Session ordering**: Flush `client_identifier`, `module`, `action`, and `ecid` (using `conn.set_ecid` or `OracleSessionAttrs` TTC flush) in deterministic order before running `session_callback` or the first statement. Run `session_callback` before any query-level `set_session_attrs` override rather than consuming staged query attributes during the callback.
- **Out-binds**: Preserve `OutBindSpec::Named` insertion order when building `OutBindsPayload::Named` in `worker.rs` (matching case-insensitively and retaining all expected out-bind keys even when metadata omits or reorders columns), and preserve `self._last_out_binds` in `driver.py` when `out_binds` is supplied (resetting to `None` only when `out_binds is None`).
- **Release rollback**: Roll back active/pinned uncommitted transactions in `SyncOracleDriver.close()` and `AsyncOracleDriver.close()` before releasing pooled clients, and ensure `OraclePoolCore::release_sync` always invokes `worker.reset_with_timeout()` when `worker.is_in_transaction()` or `may_have_open_txn` is true (including after failed autocommit or partial batch).
- **Cancel flag**: Call `self.break_handle.end_operation()` after `WorkerCommand::Close` completes in `dispatch_sync`, avoid letting stale `cancelled` bits leak across subsequent commands after `end_operation()` or `ResetIfDirty`, and preserve `ORA-01013` only for the interrupted in-flight command.

## Test Matrix

- Add Rust unit tests in `src/rs/vertebra-oracle/src/client/worker.rs` verifying `Close` disarms `OracleBreakHandle`, stale cancel flags never poison subsequent commands, `OutBindSpec::Named` preserves key order, and dirty workers roll back on release.
- Extend `src/py/tests/unit/db/adapters/oracle/test_driver.py` verifying `session_callback` runs before query `set_session_attrs`, `out_binds` captures/resets accurately across sync and async calls, and `close()` rolls back uncommitted pooled work before returning the client.

## Verification

```bash
make dev-ext EXT=oracle && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-oracle && uv run --no-sync ruff check src/py/vertebra/db/adapters/oracle/driver.py src/py/tests/unit/db/adapters/oracle/test_driver.py && uv run --no-sync mypy src/py/vertebra/db/adapters/oracle/driver.py src/py/tests/unit/db/adapters/oracle/test_driver.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/oracle/test_driver.py -q --tb=short
```

## Acceptance Criteria

- Issue `#459` criteria pass: session ordering, OUT bind handling, rollback on pool release/close, and cancel flag resets pass Rust and Python tests.
- `make dev-ext EXT=oracle`, `cargo test -p vertebra-oracle`, `ruff`, `mypy`, and `test_driver.py` pass.

## Notes & Discoveries

- `oracledb` `26.0.0-beta.6` exposes `set_client_identifier`, `set_module`, and `set_action` on `oracledb::Connection`, while its TTC `write_piggyback_end_to_end` writes `0` for `cideci` (ECID) and has no `set_ecid` API; `ensure_connected_and_flush_attrs` continues to flush `ecid` via `OracleSessionAttrs::encode_ttc_piggyback_session_attrs()` into `last_piggyback_frame` and `active_session_attrs` alongside `WorkerCommand::Connect`.
- All 73 Rust unit tests in `vertebra-oracle` and all 367 Python Oracle unit tests (`140` in `test_driver.py`) pass using zero-I/O workers and stub client/pool doubles; live Oracle Database server round-trips (including `OracleOutBindVar` metadata reordering against a live server and `ORA-01013` break socket interrupts) were not executed here because no live Oracle container was started.
- Repository-wide `make lint` was not run to avoid interference with concurrent chapter edits in shared/unrelated files; scoped `cargo fmt`, `cargo clippy -p vertebra-oracle --all-targets -- -D warnings`, `ruff check`, `ruff format --check`, `mypy`, `mypy.stubtest vertebra._oracle`, and `pyright` all passed on the touched files.
