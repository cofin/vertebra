---
type: Task
id: "ch01:t03"
chapter_id: ch01-http-ingress-and-pg-drivers
title: "Implement AsyncpgWorldDriver, PsycopgAsyncWorldDriver, and Postgres/SQLite fortune and items parity"
description: "Add isolated AsyncpgWorldDriver and PsycopgAsyncWorldDriver in db/postgres.py with DSN sanitization, and implement fetch_fortunes_* and query_items_* across Postgres and SQLite WorldDrivers."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch01:t02"
read_set:
  - "pyproject.toml:275-285"
  - "tools/benchmarks/apps/db/postgres.py:1-365"
  - "tools/benchmarks/apps/db/sqlite.py:1-294"
files:
  - pyproject.toml
  - uv.lock
  - tools/benchmarks/apps/db/postgres.py
  - tools/benchmarks/apps/db/sqlite.py
tests: []
estimated_loc: 220
plan_revision: 4
plan_commit: 5a018240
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
  - id: db-sqlite
    resource: "repo:tools/benchmarks/apps/db/sqlite.py::SQLiteWorldDriver"
    title: "SQLite WorldDrivers"
tags:
  - postgres
  - sqlite
  - asyncpg
  - psycopg
---

# `ch01:t03` — Implement AsyncpgWorldDriver, PsycopgAsyncWorldDriver, and Postgres/SQLite fortune and items parity

## Objective & Scope Boundary

Implement isolated `AsyncpgWorldDriver` (`asyncpg.create_pool`) and `PsycopgAsyncWorldDriver` (`psycopg_pool.AsyncConnectionPool` + `psycopg_pool.ConnectionPool`) in `db/postgres.py`[^db-postgres], and implement `fetch_fortunes_*` and 9-column `query_items_*` across `PostgresWorldDriver`, `PsycopgWorldDriver`, `SQLiteWorldDriver`, and `Sqlite3WorldDriver`[^db-sqlite] per `ch01` spec[^ch01-spec].

## Bounded Read Manifest

- `pyproject.toml` (`[dependency-groups].postgres-bench`) — `psycopg[binary,pool]` group entry.
- `tools/benchmarks/apps/db/postgres.py` — `PostgresWorldDriver`, `PsycopgWorldDriver`.
- `tools/benchmarks/apps/db/sqlite.py` — `SQLiteWorldDriver`, `Sqlite3WorldDriver`.

## Symbol & Signature Contracts

Reference `ch01-http-ingress-and-pg-drivers/spec.md`[^ch01-spec]:

- `pyproject.toml` + `uv.lock`: update `[dependency-groups].postgres-bench` from `"psycopg[binary]>=3.2,<3.4; python_version < '3.14'"` to `"psycopg[binary,pool]>=3.2,<3.4; python_version < '3.14'"` and relock `uv.lock` so `uv sync --group postgres-bench` installs `psycopg_pool`.

- `AsyncpgWorldDriver(config: DataBackendConfig, *, pool_size: int)`: calls `strip_shm_broker_dsn(require_postgres_dsn(config.db_dsn))`, opens `asyncpg.create_pool` lazily per event loop under `_LoopInitLocks`, and serves `SELECT id, message FROM fortune` and `SELECT id, name, category, price, quantity, active, tags, rating_score, rating_count FROM items WHERE price BETWEEN $1 AND $2 ORDER BY id LIMIT $3`; sync methods raise clear `RuntimeError` pointing callers to async targets or `psycopg`.
- `PsycopgAsyncWorldDriver(config: DataBackendConfig, *, pool_size: int)`: strips `shm_broker` from DSN, uses `psycopg_pool.AsyncConnectionPool` (`open=False`, opened lazily per event loop under `_LoopInitLocks`) for `*_async` and `psycopg_pool.ConnectionPool` for `*_sync` (`%s` placeholders).
- Keep `PsycopgWorldDriver` intact for `db_adapter="stdlib"` and add `fetch_fortunes_*` / `query_items_*` (with `strip_shm_broker_dsn`) to it.
- Extend `PostgresWorldDriver`, `SQLiteWorldDriver` (including `:memory:` and file-backed seed helpers), and `Sqlite3WorldDriver` with `fetch_fortunes_*` and 9-column `query_items_*`.

## Edge Cases & Error Semantics

- If `asyncpg`, `psycopg`, or `psycopg_pool` is missing (or fails to import on `>=3.14` free-threaded CPython), raise `RuntimeError` citing `POSTGRES_BENCH_INSTALL_HINT`.
- `PsycopgAsyncWorldDriver` calls `await ensure_task_context()` before acquiring from `AsyncConnectionPool` and closes open pools in `aclose()`.
- Parse `items.tags` uniformly whether the driver returns JSON text (`str`) or decoded `list[str]`.

## Public-Seam Test Blueprint

Covered in `ch01:t04` (`test_external_bench_drivers.py`) via SQLite execution and monkeypatched fake `asyncpg` and `psycopg_pool` harnesses.

## Verification

```bash
uv run --no-sync ruff check tools/benchmarks/apps/db/postgres.py tools/benchmarks/apps/db/sqlite.py && uv run --no-sync mypy tools/benchmarks/apps/db/postgres.py tools/benchmarks/apps/db/sqlite.py
```

## Acceptance Criteria

- `build_world_driver` resolves `"native"`, `"asyncpg"`, `"psycopg"`, and `"stdlib"` for PostgreSQL.
- Every driver in `db/postgres.py` and `db/sqlite.py` satisfies the `WorldDriver` Protocol under `mypy`.

## Notes & Discoveries

`PostgresWorldDriver` uses `PostgreSQLConfig.from_url` with existing `resolve_broker_transports`, so `shm_broker` pooling covers `/fortunes` and `/async-db` automatically.
