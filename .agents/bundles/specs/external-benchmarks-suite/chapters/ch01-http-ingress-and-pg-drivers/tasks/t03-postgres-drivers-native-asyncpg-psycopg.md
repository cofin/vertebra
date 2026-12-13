---
type: Task
id: "ch01:t03"
chapter_id: ch01-http-ingress-and-pg-drivers
title: "Implement AsyncpgWorldDriver, PsycopgAsyncWorldDriver, and fortune/items parity"
description: "Add isolated AsyncpgWorldDriver and PsycopgAsyncWorldDriver in db/postgres.py and implement fetch_fortunes_* and query_items_* across Postgres, SQLite, SQLSpec, and Advanced Alchemy WorldDrivers."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch01:t02"
read_set:
  - "tools/benchmarks/apps/db/postgres.py:1-365"
  - "tools/benchmarks/apps/db/sqlite.py:1-294"
  - "tools/benchmarks/apps/_db_orm_drivers.py:1-656"
files:
  - tools/benchmarks/apps/db/postgres.py
  - tools/benchmarks/apps/db/sqlite.py
  - tools/benchmarks/apps/_db_orm_drivers.py
tests: []
estimated_loc: 320
plan_revision: 3
plan_commit: 78303f46
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ch01-spec
    resource: "repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch01-http-ingress-and-pg-drivers/spec.md"
    title: "Chapter 01 concrete contracts"
  - id: db-postgres
    resource: "repo:tools/benchmarks/apps/db/postgres.py::PostgresWorldDriver"
    title: "PostgreSQL WorldDrivers"
  - id: db-orm
    resource: "repo:tools/benchmarks/apps/_db_orm_drivers.py::SQLSpecWorldDriver"
    title: "SQLSpec and Advanced Alchemy WorldDrivers"
tags:
  - postgres
  - asyncpg
  - psycopg
  - sqlspec
  - advanced-alchemy
---

# `ch01:t03` — Implement AsyncpgWorldDriver, PsycopgAsyncWorldDriver, and fortune/items parity

## Objective & Scope Boundary

Implement isolated `AsyncpgWorldDriver` (`asyncpg.create_pool`) and `PsycopgAsyncWorldDriver` (`psycopg_pool.AsyncConnectionPool` + `psycopg_pool.ConnectionPool`) in `db/postgres.py`[^db-postgres], and implement `fetch_fortunes_*` and `query_items_*` across all `WorldDriver` classes (`PostgresWorldDriver`, `SQLiteWorldDriver`, `Sqlite3WorldDriver`, `SQLSpecWorldDriver`, `AdvancedAlchemyWorldDriver`)[^db-orm] per `ch01` spec[^ch01-spec].

## Bounded Read Manifest

- `tools/benchmarks/apps/db/postgres.py` — `PostgresWorldDriver`, `PsycopgWorldDriver`.
- `tools/benchmarks/apps/db/sqlite.py` — `SQLiteWorldDriver`, `Sqlite3WorldDriver`.
- `tools/benchmarks/apps/_db_orm_drivers.py` — `SQLSpecWorldDriver`, `AdvancedAlchemyWorldDriver`, `FortuneModel`/`ItemModel` SQLAlchemy table mappings.

## Symbol & Signature Contracts

Reference `ch01-http-ingress-and-pg-drivers/spec.md`[^ch01-spec]:

- `AsyncpgWorldDriver(config: DataBackendConfig, *, pool_size: int)`: uses `asyncpg.create_pool` for all `*_async` methods (`SELECT id, message FROM fortune`, `SELECT id, name, category, price, quantity FROM items WHERE price BETWEEN $1 AND $2 ORDER BY id LIMIT $3`); sync methods raise clear `RuntimeError` directing callers to async ASGI/native targets or `psycopg`.
- `PsycopgAsyncWorldDriver(config: DataBackendConfig, *, pool_size: int)`: uses `psycopg_pool.AsyncConnectionPool` (`open=False`, opened lazily per event loop under `_LoopInitLocks`) for `*_async` and `psycopg_pool.ConnectionPool` for `*_sync` (`%s` placeholders).
- Keep `PsycopgWorldDriver` intact for `db_adapter="stdlib"` backward compatibility and add `fetch_fortunes_*` / `query_items_*` to it.
- Extend `PostgresWorldDriver`, `SQLiteWorldDriver` (including `:memory:` and file-backed `_seed_native_*` / `_seed_sqlite_*` helpers), `Sqlite3WorldDriver`, `SQLSpecWorldDriver`, and `AdvancedAlchemyWorldDriver` with `fetch_fortunes_*` and `query_items_*`.

## Edge Cases & Error Semantics

- If `asyncpg`, `psycopg`, or `psycopg_pool` is missing (or fails to import on `>=3.14` free-threaded CPython), raise `RuntimeError` citing `POSTGRES_BENCH_INSTALL_HINT`.
- `PsycopgAsyncWorldDriver` must call `await ensure_task_context()` before acquiring from `AsyncConnectionPool` and close open pools in `aclose()`.
- `SQLSpecWorldDriver` and `AdvancedAlchemyWorldDriver` use `$1..$3` placeholders for `+vtb`/`asyncpg` and `?` for SQLite / `%s` for `psycopg`.

## Public-Seam Test Blueprint

Covered in `ch01:t04` (`test_external_bench_drivers.py`) via SQLite live execution and mocked/fake `asyncpg` + `psycopg_pool` pool harnesses.

## Verification

```bash
uv run --no-sync ruff check tools/benchmarks/apps/db/postgres.py tools/benchmarks/apps/db/sqlite.py tools/benchmarks/apps/_db_orm_drivers.py && uv run --no-sync mypy tools/benchmarks/apps/db/postgres.py tools/benchmarks/apps/db/sqlite.py tools/benchmarks/apps/_db_orm_drivers.py
```

## Acceptance Criteria

- `build_world_driver` resolves `"native"`, `"asyncpg"`, `"psycopg"`, `"sqlspec"`, `"advanced_alchemy"`, and `"stdlib"` for PostgreSQL.
- Every `WorldDriver` satisfies the `WorldDriver` Protocol under strict `mypy`.

## Notes & Discoveries

Use `from_url` on `PostgreSQLConfig` with existing `resolve_broker_transports` in `PostgresWorldDriver` so `shm_broker` parity applies to `/fortunes` and `/async-db` too.

[^ch01-spec]: repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch01-http-ingress-and-pg-drivers/spec.md
[^db-postgres]: repo:tools/benchmarks/apps/db/postgres.py::PostgresWorldDriver
[^db-orm]: repo:tools/benchmarks/apps/_db_orm_drivers.py::SQLSpecWorldDriver
