---
type: Task
id: "ch04:t02"
chapter_id: ch04-postgres-and-oracle
title: "Create and drop Postgres logical `replication_slot` and publication DDL (#454)"
description: "Add safe SQL DDL builders and async execution helpers to create and drop Postgres `pg_replication_slots` and publications with identifier validation and if_not_exists/if_exists/temporary options."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch04:t01"
read_set:
  - "src/rs/vertebra-postgres/src/replication/mod.rs:121-180"
  - "src/rs/vertebra-postgres/src/replication/preflight.rs:109-165"
  - "src/rs/vertebra-postgres/src/replication/py_bridge.rs:663-762"
  - "src/py/vertebra/_postgres.pyi:1342-1386"
  - "src/py/tests/unit/db/adapters/postgres/test_replication.py:745-855"
files:
  - src/rs/vertebra-postgres/src/replication/mod.rs
  - src/rs/vertebra-postgres/src/replication/py_bridge.rs
  - src/py/vertebra/_postgres.pyi
tests:
  - src/py/tests/unit/db/adapters/postgres/test_replication.py
estimated_loc: 180
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: pg-repl-mod
    resource: repo:src/rs/vertebra-postgres/src/replication/mod.rs::PostgresReplicationConnection
    title: "Replication connection and session-capable pooler checks"
  - id: pg-repl-bridge
    resource: repo:src/rs/vertebra-postgres/src/replication/py_bridge.rs::AsyncPostgresReplication
    title: "PyO3 AsyncPostgresReplication bridge"
tags:
  - postgres
  - replication
  - ddl
completed_at: 2026-12-16T01:41:39Z
blocked_reason: null
---

# Task ch04:t02 — Create and drop Postgres logical `replication_slot` and publication DDL (#454)

## Objective & Scope Boundary

Add safe logical `replication_slot` and publication lifecycle helpers (`create_replication_slot`, `drop_replication_slot`, `create_publication`, `drop_publication`) on `PostgresReplicationConnection`[^pg-repl-mod] and expose them through `AsyncPostgresReplication` / `py_bridge.rs`[^pg-repl-bridge] and `src/py/vertebra/_postgres.pyi`. Covers GitHub issue `#454` only.

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/replication/mod.rs:121-180` (`PostgresReplicationConnection`)
- `src/rs/vertebra-postgres/src/replication/preflight.rs:109-165` (`validate_replication_identifier`, `quote_replication_identifier`)
- `src/rs/vertebra-postgres/src/replication/py_bridge.rs:663-762` (`AsyncPostgresReplication` and bridge helpers)
- `src/py/vertebra/_postgres.pyi:1342-1386` (`AsyncPostgresReplication` stubs)
- `src/py/tests/unit/db/adapters/postgres/test_replication.py:745-855`

## Contracts & Edge Cases

- Validate every `slot`, `publication`, `plugin` (default `"pgoutput"`), and qualified `tables` entry via `validate_replication_identifier` (schema.table split at most once, rejecting empty, NUL, or >63-byte identifiers) before dialing.
- Reject non-session pooler modes (`Transaction`, `Statement`) via `ensure_session_capable_pooler(&config)`.
- `create_replication_slot(config, slot, *, plugin="pgoutput", temporary=False, if_not_exists=False)`:
  - When `if_not_exists=True`, probe `pg_replication_slots` first and return if the `slot` already exists (verifying logical `plugin` compatibility). Otherwise issue `pg_create_logical_replication_slot($1, $2, $3)` over a standalone direct connection.
- `drop_replication_slot(config, slot, *, if_exists=False, wait=False)`:
  - When `if_exists=True`, check `pg_replication_slots` (or ignore a missing `slot`) and run `pg_drop_replication_slot($1)` (with `wait` check if active).
- `create_publication(config, publication, *, tables=None, all_tables=False, if_not_exists=False)`:
  - Reject specifying both `tables` and `all_tables=True`, and reject empty `tables` when `all_tables=False`.
  - When `if_not_exists=True`, check `pg_publication` first; emit `CREATE PUBLICATION <quoted> FOR ALL TABLES` or `FOR TABLE <quoted_tables>` with double-quoted identifiers.
- `drop_publication(config, publication, *, if_exists=False, cascade=False)`:
  - Emit `DROP PUBLICATION [IF EXISTS] <quoted> [CASCADE]`.
- Expose `@staticmethod` async helpers on `AsyncPostgresReplication` in `py_bridge.rs` accepting a connected `AsyncPostgresClient` (or config kwargs) and add matching stubs in `src/py/vertebra/_postgres.pyi`.

## Test Matrix

- Add Rust `#[cfg(test)]` tests in `src/rs/vertebra-postgres/src/replication/mod.rs` verifying SQL generation, identifier quoting/rejection, and `temporary`/`if_not_exists`/`if_exists`/`cascade` options.
- Extend `src/py/tests/unit/db/adapters/postgres/test_replication.py` with loopback wire tests covering `replication_slot` and publication create/drop idempotency (`if_not_exists`, `if_exists`), `temporary=True`, and invalid identifier rejection before I/O.

## Verification

```bash
make dev-ext EXT=postgres && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres replication && uv run --no-sync ruff check src/py/vertebra/_postgres.pyi src/py/tests/unit/db/adapters/postgres/test_replication.py && uv run --no-sync mypy src/py/vertebra/_postgres.pyi src/py/tests/unit/db/adapters/postgres/test_replication.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_replication.py -q --tb=short
```

## Acceptance Criteria

- Issue `#454` criteria pass: safe create/drop `replication_slot` and publication helpers validate identifiers, support `if_not_exists`/`if_exists`/`temporary`, and pass Rust and Python tests.
- `make dev-ext EXT=postgres`, `ruff`, `mypy`, and `test_replication.py` pass with zero errors.

## Notes & Discoveries

- `drop_replication_slot` issues `SELECT 1 FROM pg_catalog.pg_drop_replication_slot($1)` so PostgreSQL returns `INT4_OID` (23) rather than `VOID_OID` (2278), avoiding an extra `pg_type` catalog lookup round-trip on every drop.
- `AsyncPostgresReplication` staticmethods accept either an `AsyncPostgresClient` or a `Mapping[str, Any]` of connection config kwargs (`RawPostgresOptions` keys, including `pooler_mode`) and validate pooler mode, identifiers, and `tables`/`all_tables` combinations synchronously before dialing or spawning tasks.
- Verified with `make dev-ext EXT=postgres`, `cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets -- -D warnings`, `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres replication` (with `.venv` `PYTHONPATH`/`PYTHONHOME`), `ruff check`/`format --check`, `mypy`, `mypy.stubtest vertebra._postgres`, and `pytest src/py/tests/unit/db/adapters/postgres/test_replication.py` (44 passed) against `_ScriptedReplicationServer`; live Docker PostgreSQL execution was not run in this task.
