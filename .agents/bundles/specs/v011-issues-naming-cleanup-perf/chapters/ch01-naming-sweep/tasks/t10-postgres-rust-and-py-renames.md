---
type: Task
id: "ch01-naming-sweep:t10"
chapter_id: ch01-naming-sweep
title: "Rename Rust and Python PostgreSQL bindings, change stream, and pipeline classes"
description: "Rename PgLoopDetachSignal to _PgLoopDetachSignal, PgJson to PgJSON (including Rust getattr lookup), ParsedPostgresDsn, SqlPostgresCheckpointStore, PostgresChangeSource, and pipeline protocols/leases across vertebra-postgres and Python postgres adapters."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch01-naming-sweep:t01"
  - "ch01-naming-sweep:t09"
  - "ch01-naming-sweep:t11"
read_set:
  - "src/rs/vertebra-postgres/src/cursor.rs:995-1042"
  - "src/rs/vertebra-postgres/src/python_values.rs:70-90"
  - "src/rs/vertebra-postgres/src/python_values.rs:505-520"
  - "src/rs/vertebra-postgres/tests/postgres_pgoutput_tests.rs:355-370"
  - "src/rs/vertebra-postgres/tests/python_value_contract.rs:50-65"
  - "src/py/vertebra/db/adapters/postgres/__init__.py:1-130"
  - "src/py/vertebra/db/adapters/postgres/_dsn.py:1-50"
  - "src/py/vertebra/db/adapters/postgres/types.py:310-370"
  - "src/py/vertebra/db/adapters/postgres/change_stream.py:1-90"
  - "src/py/vertebra/db/adapters/postgres/pipeline.py:1-85"
  - "src/py/vertebra/db/adapters/postgres/_sync.py:1-50"
  - "src/py/vertebra/db/adapters/postgres/_async.py:1-50"
  - "src/py/tests/integration/db/test_driver_conformance.py:50-95"
files:
  - src/rs/vertebra-postgres/src/cursor.rs
  - src/rs/vertebra-postgres/src/python_values.rs
  - src/rs/vertebra-postgres/tests/postgres_pgoutput_tests.rs
  - src/rs/vertebra-postgres/tests/python_value_contract.rs
  - src/py/vertebra/db/adapters/postgres/__init__.py
  - src/py/vertebra/db/adapters/postgres/_async.py
  - src/py/vertebra/db/adapters/postgres/_base.py
  - src/py/vertebra/db/adapters/postgres/_dsn.py
  - src/py/vertebra/db/adapters/postgres/_sync.py
  - src/py/vertebra/db/adapters/postgres/binds.py
  - src/py/vertebra/db/adapters/postgres/change_stream.py
  - src/py/vertebra/db/adapters/postgres/options.py
  - src/py/vertebra/db/adapters/postgres/pipeline.py
  - src/py/vertebra/db/adapters/postgres/types.py
tests:
  - src/py/tests/unit/db/adapters/postgres/_doubles/notification_harness.py
  - src/py/tests/unit/db/adapters/postgres/_doubles/ports.py
  - src/py/tests/unit/db/adapters/postgres/test_adapters.py
  - src/py/tests/unit/db/adapters/postgres/test_change_stream.py
  - src/py/tests/unit/db/adapters/postgres/test_driver.py
  - src/py/tests/unit/db/adapters/postgres/test_options_and_binds.py
  - src/py/tests/unit/db/adapters/postgres/test_pipeline.py
  - src/py/tests/unit/db/adapters/postgres/test_types.py
  - src/py/tests/integration/db/test_postgres_replication_live.py
  - src/py/tests/integration/db/test_driver_conformance.py
estimated_loc: 185
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-pg-values
    resource: src/rs/vertebra-postgres/src/python_values.rs
    title: "Rust PostgreSQL Python value binding and PgJson lookup"
  - id: src-pg-types
    resource: src/py/vertebra/db/adapters/postgres/types.py
    title: "Python PostgreSQL value wrappers"
  - id: src-pg-cdc
    resource: src/py/vertebra/db/adapters/postgres/change_stream.py
    title: "PostgreSQL logical replication change stream"
tags:
  - naming
  - rust
  - python
  - postgres
---

# Task t10 — Rename Rust and Python PostgreSQL bindings, change stream, and pipeline classes

## Objective & Scope Boundary

Execute all Rust and Python PostgreSQL clean-break renames across `vertebra-postgres` [^src-pg-values] and `src/py/vertebra/db/adapters/postgres/` [^src-pg-types] [^src-pg-cdc]. Update `_RustCompletionDrainer` -> `_CompletionDrainer` in postgres test harnesses, and update both `PgJSON` and `DB2Config`/`SyncDB2Driver`/`AsyncDB2Driver` in `test_driver_conformance.py`. AWS token provider imports in `postgres/options.py` and `postgres/config.py` are already updated by `t11`.

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/cursor.rs:995-1042` — `PgLoopDetachSignal` pyclass definition.
- `src/rs/vertebra-postgres/src/python_values.rs:70-90` and `505-520` — `get_ty(&pg_types, "PgJson")` and OID bind error message.
- `src/rs/vertebra-postgres/tests/{postgres_pgoutput_tests,python_value_contract}.rs` — `getattr("PgJson")` test lookups.
- `src/py/vertebra/db/adapters/postgres/{__init__,_dsn,_base,_sync,_async,binds,change_stream,options,pipeline,types}.py` — all Python PostgreSQL type, DSN, CDC, and pipeline classes.
- `src/py/tests/integration/db/test_driver_conformance.py:50-95` — `Db2Config`, `SyncDb2Driver`, `AsyncDb2Driver`, and `PgJson` conformance imports.

## Contracts & Edge Cases

- Rust `vertebra-postgres`:
  - Annotate `PgLoopDetachSignal` at `cursor.rs:997` with `#[pyclass(name = "_PgLoopDetachSignal", frozen, immutable_type)]` (and rename struct to `_PgLoopDetachSignal` or keep internal Rust identifier matching `name = "_PgLoopDetachSignal"`).
  - Update `python_values.rs:80` `get_ty(&pg_types, "PgJSON")?` and `python_values.rs:512` `"cannot bind PgJSON to non-JSON target OID {oid}"`, plus both Rust integration tests (`getattr("PgJSON")`).
- Python `db/adapters/postgres/` (zero aliases):
  - `PgJson` -> `PgJSON` (including error strings `"PgJSON ..."` in `types.py` and `pipeline.py`).
  - `ParsedPostgresDsn` -> `ParsedPostgresDSN`.
  - `SqlPostgresCheckpointStore` -> `SQLPostgresCheckpointStore`.
  - `PostgresChangeSource` -> `AsyncPostgresChangeStreamSource`.
  - `SyncPipelineClientProtocol` -> `SyncPostgresPipelineClientProtocol`, `AsyncPipelineClientProtocol` -> `AsyncPostgresPipelineClientProtocol`.
  - `_PooledSyncPipelineLease` -> `_SyncPipelineLease`, `_PooledAsyncPipelineLease` -> `_AsyncPipelineLease`.
- Update `_RustCompletionDrainer` -> `_CompletionDrainer` in `tests/unit/db/adapters/postgres/_doubles/notification_harness.py` and `test_driver.py`.
- Update `test_driver_conformance.py` for `PgJSON`, `DB2Config`, `SyncDB2Driver`, and `AsyncDB2Driver`.
- Rebuild `EXT=postgres` before running Python tests.

## Test Matrix

- Rust `vertebra-postgres` unit and integration contract tests (`cargo test -p vertebra-postgres -q`).
- `mypy.stubtest vertebra._postgres`.
- Python PostgreSQL unit tests (`src/py/tests/unit/db/adapters/postgres/`).

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres -q
make dev-ext EXT=postgres
uv run --no-sync python -m mypy.stubtest vertebra._postgres
uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/ -q --tb=short
```

## Acceptance Criteria

- Zero occurrences of `PgJson`, `ParsedPostgresDsn`, `SqlPostgresCheckpointStore`, `PostgresChangeSource`, `SyncPipelineClientProtocol`, `AsyncPipelineClientProtocol`, `_PooledSyncPipelineLease`, `_PooledAsyncPipelineLease`, or `_RustCompletionDrainer` remain in owned files.
- Rust `python_values.rs` binds `PgJSON` cleanly across both Rust and Python tests.
- All verification commands exit `0`.

[^src-pg-values]: `src/rs/vertebra-postgres/src/python_values.rs` — Rust PostgreSQL Python value binding and PgJson lookup.
[^src-pg-types]: `src/py/vertebra/db/adapters/postgres/types.py` — Python PostgreSQL value wrappers.
[^src-pg-cdc]: `src/py/vertebra/db/adapters/postgres/change_stream.py` — PostgreSQL logical replication change stream.
