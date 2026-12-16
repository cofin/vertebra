---
type: Task
id: "ch06:t09"
chapter_id: ch06-mssql-db2-sybase-mongodb-datafusion
title: "Db2 broker DbRpcOp::Cancel and progressive LOB handling (#542)"
description: "Wire Db2BrokerBackend DbRpcOp::Cancel to active DRDA interrupt handles and materialize Db2CellValue::Lob values cleanly instead of returning DbRpcScalar::Null."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-db2/src/broker.rs:177-276"
  - "src/rs/vertebra-db2/src/broker.rs:340-360"
  - "src/rs/vertebra-db2/src/runner.rs:265-441"
  - "src/rs/vertebra-db2/src/streaming.rs:322-385"
files:
  - src/rs/vertebra-db2/src/broker.rs
  - src/rs/vertebra-db2/src/runner.rs
tests:
  - src/rs/vertebra-db2/tests/drda_replay.rs
estimated_loc: 170
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b663cba5b
sources:
  - id: db2-broker
    resource: "repo:src/rs/vertebra-db2/src/broker.rs::Db2BrokerBackend"
    title: "Db2 SHM broker backend and DBRPC execution"
tags:
  - db2
  - broker
  - lob
  - rust
completed_at: 2026-12-16T19:06:06Z
blocked_reason: null
---

# Task ch06:t09 — Db2 broker DbRpcOp::Cancel and progressive LOB handling (#542)

## Objective & Scope Boundary

Wire `Db2BrokerBackend`'s `DbRpcOp::Cancel` handler to active DRDA `Db2CancelHandle` instances and materialize `Db2CellValue::Lob` values cleanly in broker DBRPC query execution instead of dropping them to `DbRpcScalar::Null`[^db2-broker]. Covers the Db2 portion of GitHub issue `#542`.

## Bounded Read Manifest

- `src/rs/vertebra-db2/src/broker.rs:177-276` (`db2_cell_to_scalar`, `DbRpcOp::Execute`)
- `src/rs/vertebra-db2/src/broker.rs:340-360` (`DbRpcOp::Cancel`, `close_pool`)
- `src/rs/vertebra-db2/src/runner.rs:265-441` (`Db2StatementRunner::run_statement`)
- `src/rs/vertebra-db2/src/streaming.rs:322-385` (`Db2ExtractedLob` LOB read pattern)

## Contracts & Edge Cases

- In `src/rs/vertebra-db2/src/broker.rs`:
  - Maintain a thread-safe map of active `pool_id -> Vec<Db2CancelHandle>` (or `HashMap<u64, Db2CancelHandle>`) guarded around `DbRpcOp::Execute` / `Begin` / `Commit` / `Rollback` / `Savepoint` so `DbRpcOp::Cancel` calls `handle.interrupt().await` on active handles for `pool_id`, returning `encode_db2_err` if an interrupt fails with a non-closed error and `ok_count(req_id, 0, None)` on success or when idle.
  - Replace `Db2CellValue::Lob(_) => DbRpcScalar::Null` in `db2_cell_to_scalar`: add an explicit bounded LOB materialization helper (`run_statement_materializing_lobs` in `runner.rs` or inline `conn.upstream_mut()` LOB pull inside `Db2BrokerBackend::execute`) that pulls progressive `Db2LobValue` chunks via `justybase_db2` into `Db2CellValue::Bytes` (binary BLOB) or `Db2CellValue::String` (CLOB/DBCLOB/XML) before returning `conn.return_to_pool().await`.
  - Reject oversized LOB payloads exceeding `config.lob_chunk_size` safety cap or unmaterialized `Db2CellValue::Lob` defensively with `Db2Error::data(...)` rather than silently emitting `Null`.

## Test Matrix

- Add unit tests in `src/rs/vertebra-db2/src/broker.rs` and `src/rs/vertebra-db2/tests/drda_replay.rs` verifying:
  - `DbRpcOp::Cancel` triggers the registered `Db2CancelHandle` for `pool_id` (and succeeds cleanly when idle, or surfaces `NotSupported`/`Db2Error` appropriately).
  - `Db2CellValue::Lob` handling in `Db2StatementRunner` / `Db2BrokerBackend` materializes LOB payloads cleanly into `DbRpcScalar::Bytes` / `DbRpcScalar::Str` without dropping to `Null`.

## Verification

```bash
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-db2 --all-targets -- -D warnings) && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 && make dev-ext EXT=db2
```

## Acceptance Criteria

- `Db2BrokerBackend` `DbRpcOp::Cancel` is wired to active session cancel handles.
- Progressive Db2 LOB values serialize as bytes or text over DBRPC instead of `Null`.
- `cargo clippy` and `cargo test -p vertebra-db2` pass with zero warnings.
