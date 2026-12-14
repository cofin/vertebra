---
type: Task
id: "ch01:t05"
chapter_id: ch01-http-ingress-and-pg-drivers
title: "Add SQLSpec ProxyAsyncConfig SHM broker support and ORM fortune/items parity"
description: "Extend SQLSpecWorldDriver in _db_orm_drivers.py to support upstream_asyncpg and upstream_psycopg with ProxyAsyncConfig/ProxySyncConfig SHM broker leases and implement fortune/items parity across SQLSpec and Advanced Alchemy."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch01:t02"
read_set:
  - "tools/benchmarks/apps/_db_orm_drivers.py:1-656"
  - "src/py/vertebra/extensions/sqlspec/plugin.py:310-576"
files:
  - tools/benchmarks/apps/_db_orm_drivers.py
tests: []
estimated_loc: 190
plan_revision: 4
plan_commit: 5a018240
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ch01-spec
    resource: "repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch01-http-ingress-and-pg-drivers/spec.md"
    title: "Chapter 01 concrete contracts"
  - id: db-orm
    resource: "repo:tools/benchmarks/apps/_db_orm_drivers.py::SQLSpecWorldDriver"
    title: "SQLSpec and Advanced Alchemy WorldDrivers"
  - id: sqlspec-proxy
    resource: "repo:src/py/vertebra/extensions/sqlspec/plugin.py::ProxyAsyncConfig"
    title: "SQLSpec SHM broker proxy config"
tags:
  - sqlspec
  - advanced-alchemy
  - postgres
  - shm-broker
---

# `ch01:t05` — Add SQLSpec ProxyAsyncConfig SHM broker support and ORM fortune/items parity

## Objective & Scope Boundary

Extend `SQLSpecWorldDriver` and `AdvancedAlchemyWorldDriver` in `tools/benchmarks/apps/_db_orm_drivers.py`[^db-orm] so upstream SQLSpec `asyncpg` and `psycopg` configurations can run both directly (`per_worker`) and wrapped in `ProxyAsyncConfig` / `ProxySyncConfig`[^sqlspec-proxy] (`shm_broker`), and add `fetch_fortunes_*` and 9-column `query_items_*` parity per `ch01` spec[^ch01-spec].

## Bounded Read Manifest

- `tools/benchmarks/apps/_db_orm_drivers.py` — `rewrite_sqlalchemy_url`, `SQLSpecWorldDriver`, `AdvancedAlchemyWorldDriver`.
- `src/py/vertebra/extensions/sqlspec/plugin.py` — `ProxyAsyncConfig`, `ProxySyncConfig`.

## Symbol & Signature Contracts

Reference `ch01-http-ingress-and-pg-drivers/spec.md`[^ch01-spec]:

- `SQLSpecWorldDriver` flavor handling for `backend == "postgres"`:
  - `"vertebra"`: `PostgresAsyncConfig` / `PostgresSyncConfig` (unchanged pool/broker wiring).
  - `"upstream"` / `"upstream_asyncpg"`: builds `sqlspec.adapters.asyncpg.AsyncpgConfig(connection_config={"dsn": strip_shm_broker_dsn(self.db_target), "min_size": 1, "max_size": self.pool_size})`. When `self.share_pool` (`broker_mode == "shm_broker"`), acquires `resolve_async_broker_transport(self.config.broker_mode, pool_size=self.pool_size)` and wraps in `ProxyAsyncConfig(upstream_cfg, broker=async_broker)` (`ProxySyncConfig` over `PsycopgSyncConfig` for sync).
  - `"upstream_psycopg"`: builds `sqlspec.adapters.psycopg.PsycopgAsyncConfig(connection_config={"conninfo": strip_shm_broker_dsn(self.db_target), "min_size": 1, "max_size": self.pool_size})` (and `PsycopgSyncConfig` for sync), wrapping in `ProxyAsyncConfig` / `ProxySyncConfig` when `self.share_pool` is `True`.
- SQL placeholder routing:
  - SQLite uses `?`.
  - PostgreSQL `"upstream_psycopg"` (sync and async) and `"upstream"` sync use `%s`.
  - PostgreSQL `"vertebra"`, `"upstream"` async, and `"upstream_asyncpg"` async use `$1..$3`.
- Event-loop context & teardown:
  - Widen `if self.flavor == "upstream":` to `if self.flavor != "vertebra":` before `await ensure_task_context()` on all async methods so `"upstream_asyncpg"` and `"upstream_psycopg"` stay safe under `PyIter_Send`.
  - In `aclose()`, `await cfg.provider.close()` when present on `ProxyAsyncConfig`, `await` `cfg._close_pool()` / `close_pool()`, and `await async_broker.close()` for any broker transport created by the driver.
- `AdvancedAlchemyWorldDriver`: strips `shm_broker` on non-`vertebra` URLs in `rewrite_sqlalchemy_url`, adds `FortuneModel` and 9-column `ItemModel` mappings, and implements `fetch_fortunes_*` and `query_items_*`.

## Edge Cases & Error Semantics

- Raise actionable `RuntimeError` citing `POSTGRES_BENCH_INSTALL_HINT` when `asyncpg` or `psycopg`/`psycopg_pool` is absent on upstream flavors.
- If `broker_mode == "shm_broker"` but no SHM broker env (`VERTEBRA_BROKER_SHM_FD` / `VERTEBRA_BROKER_SHM`) is active in local tests, handle `async_broker is None` cleanly (keeping direct upstream config or explicit fallback matching `resolve_async_broker_transport`).
- Decode `items.tags` uniformly across JSON text (`str`) and `list[str]` values returned by SQLSpec or SQLAlchemy drivers.

## Public-Seam Test Blueprint

Covered in `ch01:t04` (`test_external_bench_drivers.py`): SQLSpec SQLite `fortune`/`items` queries, `ProxyAsyncConfig` wrapping for `upstream_asyncpg` and `upstream_psycopg` under `broker_mode="shm_broker"` with DSN stripping, `%s` vs `$1` placeholder selection, and provider/pool teardown.

## Verification

```bash
uv run --no-sync ruff check tools/benchmarks/apps/_db_orm_drivers.py && uv run --no-sync mypy tools/benchmarks/apps/_db_orm_drivers.py
```

## Acceptance Criteria

- Both `SQLSpecWorldDriver` and `AdvancedAlchemyWorldDriver` satisfy the `WorldDriver` Protocol under `mypy`.
- `upstream_asyncpg` and `upstream_psycopg` wrap upstream SQLSpec configs in `ProxyAsyncConfig` when `broker_mode == "shm_broker"` and never pass `?shm_broker=true` to `asyncpg` or `psycopg`.

## Notes & Discoveries

`SQLSpecAsyncProvider` executes in-process per worker while `AsyncBrokerTransport` coordinates global SHM leases across workers under the shared 40-connection budget.
