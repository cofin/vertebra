---
type: Task
id: "ch04:t10"
chapter_id: ch04-postgres-and-oracle
title: "Add native Oracle sessionless transaction and TXN_PRIORITY worker/driver hooks (#461)"
description: "Implement WorkerCommand variants for Oracle 26ai sessionless transactions, TXN_PRIORITY, and suspend_on_success execution in worker.rs, client/py.rs, and Python SyncOracleDriver/AsyncOracleDriver."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch04:t08"
read_set:
  - "src/rs/vertebra-oracle/src/client/worker.rs:237-285"
  - "src/rs/vertebra-oracle/src/client/worker.rs:517-542"
  - "src/rs/vertebra-oracle/src/client/py.rs:477-627"
  - "src/rs/vertebra-oracle/src/notify.rs:925-945"
  - "src/rs/vertebra-oracle/src/lib.rs:295-375"
  - "src/rs/vertebra-oracle/src/cursor/callable.rs:328-345"
  - "src/rs/vertebra-oracle/src/cursor/reply.rs:492-526"
  - "src/py/vertebra/db/adapters/oracle/driver.py:682-762"
  - "src/py/vertebra/db/adapters/oracle/driver.py:1450-1530"
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/core.py:575-650"
files:
  - src/rs/vertebra-oracle/src/client/worker.rs
  - src/rs/vertebra-oracle/src/client/py.rs
  - src/rs/vertebra-oracle/src/notify.rs
  - src/rs/vertebra-oracle/src/lib.rs
  - src/rs/vertebra-oracle/src/cursor/callable.rs
  - src/rs/vertebra-oracle/src/cursor/reply.rs
  - src/py/vertebra/db/adapters/oracle/driver.py
tests:
  - src/py/tests/unit/db/adapters/oracle/test_driver.py
estimated_loc: 220
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: ora-worker-cmd
    resource: repo:src/rs/vertebra-oracle/src/client/worker.rs::WorkerCommand
    title: "Oracle worker command enum and transaction handlers"
  - id: ora-client-py
    resource: repo:src/rs/vertebra-oracle/src/client/py.rs::SyncOracleClient
    title: "PyO3 SyncOracleClient and AsyncOracleClient methods"
  - id: ora-driver-tx
    resource: repo:src/py/vertebra/db/adapters/oracle/driver.py::SyncOracleDriver.begin
    title: "Python Oracle driver transaction lifecycle"
tags:
  - oracle
  - sessionless
  - txn-priority
completed_at: 2026-12-16T01:52:06Z
blocked_reason: null
---

# Task ch04:t10 — Add native Oracle sessionless transaction and TXN_PRIORITY worker/driver hooks (#461)

## Objective & Scope Boundary

Implement Oracle 26ai sessionless transaction (`begin_sessionless_transaction`, `resume_sessionless_transaction`, `suspend_sessionless_transaction`), `set_transaction_priority`, and `suspend_on_success` execution support across `worker.rs`[^ora-worker-cmd], `client/py.rs`[^ora-client-py], and `SyncOracleDriver` / `AsyncOracleDriver`[^ora-driver-tx]. Cursor `suspend_on_success` signatures and `_oracle.pyi` stubs follow in `ch04:t11`.

## Bounded Read Manifest

- `src/rs/vertebra-oracle/src/client/worker.rs:237-285` (`WorkerCommand`) and `517-542` (transaction commands)
- `src/rs/vertebra-oracle/src/client/py.rs:477-627` (`SyncOracleClient` / `AsyncOracleClient` `begin`, `commit`, `rollback`, `execute`)
- `src/rs/vertebra-oracle/src/notify.rs:925-945`, `src/rs/vertebra-oracle/src/lib.rs:295-375`, `src/rs/vertebra-oracle/src/cursor/callable.rs:328-345`, and `src/rs/vertebra-oracle/src/cursor/reply.rs:492-526` (`WorkerCommand::Execute` constructors and `WorkerReply` match in `lib.rs`)
- `src/py/vertebra/db/adapters/oracle/driver.py:682-762` (`SyncOracleDriver` TX methods) and `1450-1530` (`AsyncOracleDriver` TX methods)
- `src/py/vertebra/extensions/sqlspec/adapters/oracle/core.py:575-650` (`validate_sessionless_transaction_args`, `normalize_oracle_transaction_priority`)

## Contracts & Edge Cases

- In `worker.rs` and `client/py.rs`:
  - Add `BeginSessionless { txid: Option<Vec<u8>>, timeout: u32, defer_round_trip: bool }`, `ResumeSessionless { txid: Vec<u8>, timeout: u32, defer_round_trip: bool }`, `SuspendSessionless`, and `SetTransactionPriority(String)` to `WorkerCommand`, plus `suspend_on_success: bool` on `WorkerCommand::Execute` (and `WorkerReply::Bytes(Vec<u8>)`).
  - Update every existing `WorkerCommand::Execute` constructor in `src/rs/vertebra-oracle/src/notify.rs:930`, `src/rs/vertebra-oracle/src/lib.rs:303`, `src/rs/vertebra-oracle/src/cursor/callable.rs:333`, and `src/rs/vertebra-oracle/src/cursor/reply.rs:501,518` (plus the `WorkerReply` match in `src/rs/vertebra-oracle/src/lib.rs:371`) with `suspend_on_success: false` so `vertebra-oracle` compiles; `ch04:t11` wires cursor `suspend_on_success` in `cursor/mod.rs` and `cursor/reply.rs`.
  - Validate `txid` (1..=64 bytes when provided; generate a 16/32-byte random ID when `None` on begin) and `priority` (`DEFAULT`, `LOW`, `MEDIUM`, `HIGH`), executing `DBMS_TRANSACTION.START_TRANSACTION` / `RESUME_TRANSACTION` / `SUSPEND_TRANSACTION` and `ALTER SESSION SET TXN_PRIORITY = <level>` when connected (or updating `in_transaction` and deferred flags when `defer_round_trip=True`, flushing before the next statement).
  - When `suspend_on_success=True` on `execute`, execute the statement inside the active transaction without autocommit and suspend on success.
- In `src/py/vertebra/db/adapters/oracle/driver.py`:
  - Expose `begin_sessionless_transaction`, `resume_sessionless_transaction`, `suspend_sessionless_transaction`, and `set_transaction_priority` on both `SyncOracleDriver` and `AsyncOracleDriver`, pinning/unpinning pooled leases just like `begin()` / `commit()` / `rollback()` (`suspend_sessionless_transaction()` releases the pooled lease without rolling back).
  - Thread `suspend_on_success: bool = False` through `SyncOracleDriver.execute` / `AsyncOracleDriver.execute` when passed.

## Test Matrix

- Add Rust unit tests in `src/rs/vertebra-oracle/src/client/worker.rs` verifying sessionless state transitions (`defer_round_trip`, suspend clearing `in_transaction`, resume validation, invalid `txid` / `TXN_PRIORITY` rejection).
- Extend `src/py/tests/unit/db/adapters/oracle/test_driver.py` with sync/async tests covering `begin_sessionless_transaction`, `resume_sessionless_transaction`, `suspend_sessionless_transaction` (including pool lease release without rollback), `set_transaction_priority`, and `execute(..., suspend_on_success=True)`.

## Verification

```bash
make dev-ext EXT=oracle && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-oracle && uv run --no-sync ruff check src/py/vertebra/db/adapters/oracle/driver.py src/py/tests/unit/db/adapters/oracle/test_driver.py && uv run --no-sync mypy src/py/vertebra/db/adapters/oracle/driver.py src/py/tests/unit/db/adapters/oracle/test_driver.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/oracle/test_driver.py -q --tb=short
```

## Acceptance Criteria

- Worker, native client, and Python driver sessionless transaction and `TXN_PRIORITY` APIs pass Rust and Python driver tests cleanly.
- `make dev-ext EXT=oracle`, `cargo test -p vertebra-oracle`, `ruff`, `mypy`, and `test_driver.py` pass.
