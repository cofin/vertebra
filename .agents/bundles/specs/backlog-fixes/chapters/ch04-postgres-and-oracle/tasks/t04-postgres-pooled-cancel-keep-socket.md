---
type: Task
id: "ch04:t04"
chapter_id: ch04-postgres-and-oracle
title: "Wire query cancellation for pooled Postgres queries without retiring healthy sockets (#456)"
description: "Deliver out-of-band CancelRequest for pooled queries in cursor.rs and pool.rs, drain cancelled streams cleanly to ReadyForQuery, and return healthy connections to the idle pool instead of retiring them."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch04:t01"
read_set:
  - "src/rs/vertebra-postgres/src/cursor.rs:427-433"
  - "src/rs/vertebra-postgres/src/cursor.rs:1039-1069"
  - "src/rs/vertebra-postgres/src/pool.rs:380-420"
  - "src/rs/vertebra-postgres/src/session/connection_query.rs:273-400"
  - "src/rs/vertebra-postgres/src/session/connection_query.rs:494-610"
  - "src/rs/vertebra-postgres/src/cancel.rs:125-240"
  - "src/py/tests/unit/db/adapters/postgres/test_cancel.py:412-458"
files:
  - src/rs/vertebra-postgres/src/cursor.rs
  - src/rs/vertebra-postgres/src/pool.rs
  - src/rs/vertebra-postgres/src/session/connection_query.rs
tests:
  - src/py/tests/unit/db/adapters/postgres/test_cancel.py
estimated_loc: 190
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: pg-cursor-single
    resource: repo:src/rs/vertebra-postgres/src/cursor.rs::spawn_single_call_prepared
    title: "Pooled single-call async task and cancel closure"
  - id: pg-pool-oneshot
    resource: repo:src/rs/vertebra-postgres/src/pool.rs::PostgresPool.query_oneshot
    title: "Pooled oneshot query lease acquire and release"
  - id: pg-cancel
    resource: repo:src/rs/vertebra-postgres/src/cancel.rs::PostgresCancelHandle
    title: "Out-of-band PostgreSQL CancelRequest handle"
tags:
  - postgres
  - cancel
  - pool
completed_at: 2026-12-16T01:39:37Z
blocked_reason: null
---

# Task ch04:t04 — Wire query cancellation for pooled Postgres queries without retiring healthy sockets (#456)

## Objective & Scope Boundary

Deliver out-of-band PostgreSQL `CancelRequest` messages for pooled queries in `cursor.rs`[^pg-cursor-single] and `pool.rs`[^pg-pool-oneshot] using `PostgresCancelHandle`[^pg-cancel], drain cancelled query errors to `ReadyForQuery` in `connection_query.rs`, and return synchronized idle sockets to the pool without retiring healthy connections. Covers GitHub issue `#456` only.

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/cursor.rs:427-433` (`run_statement` `CursorSource::Pool`)
- `src/rs/vertebra-postgres/src/cursor.rs:1039-1069` (`spawn_single_call_prepared`)
- `src/rs/vertebra-postgres/src/pool.rs:380-420` (`PostgresPool.query_oneshot`)
- `src/rs/vertebra-postgres/src/session/connection_query.rs:273-400` (`drive_extended_response_loop`) and `494-610` (`query`)
- `src/rs/vertebra-postgres/src/cancel.rs:125-240` (`CancelOutcome`, `PostgresCancelHandle`)
- `src/py/tests/unit/db/adapters/postgres/test_cancel.py:412-458`

## Contracts & Edge Cases

- Scope cancel-with-drain socket reuse to pooled one-shot queries (`CursorSource::Pool` / `PostgresPool::query_oneshot`); explicit `pool.acquire()` `SessionHandle` checkouts preserve their existing cancel-sent retirement contract (verified by `test_asyncio_wait_for_timeout_on_max_size_1_pool_retires_backend_and_restores_capacity` in `src/py/tests/unit/db/adapters/postgres/test_cancel.py:412-458`).
- In `PostgresPool::query_oneshot` and `run_statement_cancellable` (`CursorSource::Pool`), register the leased connection's `PostgresCancelHandle` on `AsyncOpControl` (or cancellation token) before writing frames on the wire so `Future` cancellation or `asyncio.wait_for` triggers `CancelRequest` with the connection's backend PID and secret key.
- When a pooled one-shot query is cancelled on the wire:
  - Drain incoming backend frames within `reset_timeout` until `ReadyForQuery` (`'I'`) arrives (consuming `ErrorResponse` `57014`).
  - If `ReadyForQuery` arrives with `exchange_state == ExchangeState::Idle`, `transaction_status == TransactionStatus::Idle`, and `lease.is_closed()` is false, release/reset the connection back to the pool's idle queue instead of marking `retire = true`.
  - Retain socket retirement (`lease.mark_retire()`) whenever drain times out, protocol framing breaks, or an ambient transaction/portal was active.
- Keep existing `SessionHandle` retirement tests in `src/py/tests/unit/db/adapters/postgres/test_cancel.py:412-458` intact and add new tests for pooled one-shot cancel and backend PID reuse.

## Test Matrix

- Add Rust unit tests in `src/rs/vertebra-postgres/src/pool.rs` verifying `CancelRequest` delivery for `query_oneshot` and backend PID reuse on subsequent acquire when `ReadyForQuery` drains cleanly, plus retirement on drain timeout.
- Extend `src/py/tests/unit/db/adapters/postgres/test_cancel.py` verifying pooled `AsyncPostgresPool` / `AsyncPostgreSQLDriver` query cancellation sends `CancelRequest` and reuses the same backend PID for subsequent queries.

## Verification

```bash
make dev-ext EXT=postgres && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres pool && uv run --no-sync ruff check src/py/tests/unit/db/adapters/postgres/test_cancel.py && uv run --no-sync mypy src/py/tests/unit/db/adapters/postgres/test_cancel.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_cancel.py -q --tb=short
```

## Acceptance Criteria

- Issue `#456` criteria pass: cancelling a pooled query sends `CancelRequest`, drains cleanly to `ReadyForQuery`, and keeps healthy sockets reusable in the pool.
- `make dev-ext EXT=postgres`, Rust `pool` tests, `ruff`, `mypy`, and `test_cancel.py` pass.
