---
type: Task
id: "ch05:t04"
chapter_id: ch05-sqlspec-and-python-db
title: "Pre-format static SQL and consolidate SQLSpec stores, Litestar stores, and SQLSpecRateLimitStore"
description: "Pre-format static SQL in __init__ across store.py, litestar.py, 12 adapters/*/litestar.py, and SQLSpecRateLimitStore (switching to select_value), while executing Stream 4 declarative AdapterLitestarStore and _DialectSpec consolidation (net -1,100 to -1,350 LOC)."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch05:t01"
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch05-sqlspec-and-python-db/spec.md
  - src/py/vertebra/extensions/sqlspec/store.py
  - src/py/vertebra/extensions/sqlspec/litestar.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/litestar.py
  - src/py/vertebra/framework/security/rate_limit.py
files:
  - src/py/vertebra/extensions/sqlspec/store.py
  - src/py/vertebra/extensions/sqlspec/litestar.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/litestar.py
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/litestar.py
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/litestar.py
  - src/py/vertebra/extensions/sqlspec/adapters/db2/litestar.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/litestar.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/litestar.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/litestar.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/litestar.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/litestar.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/litestar.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/litestar.py
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/litestar.py
  - src/py/vertebra/framework/security/rate_limit.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_stacks.py
  - src/py/tests/unit/framework/security/test_rate_limit.py
estimated_loc: 1250
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:58:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch-spec
    resource: ../spec.md
    title: "Chapter 05 specification and Stream 4 store consolidation"
  - id: sqlspec-audit
    resource: ../../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md
    title: "SQLSpec Stream 4 and rate_limit.py SQL pre-formatting findings"
  - id: sqlspec-store
    resource: repo:src/py/vertebra/extensions/sqlspec/store.py
    title: "SQLSpecStore per-call SQL building and inspect.signature calls"
  - id: sqlspec-litestar
    resource: repo:src/py/vertebra/extensions/sqlspec/litestar.py
    title: "Shared Litestar SQLSpec session store base"
  - id: sec-ratelimit
    resource: repo:src/py/vertebra/framework/security/rate_limit.py::SQLSpecRateLimitStore
    title: "SQLSpecRateLimitStore per-hit SQL formatting and select_one"
tags:
  - performance
  - debloat
  - sqlspec
  - litestar
  - rate-limit
---

# Pre-Format SQLSpec Store, Litestar, and Rate-Limit SQL

## Objective & Scope Boundary

Eliminate per-request SQL string interpolation and identifier re-validation in `store.py`, all 12 `adapters/*/litestar.py` stores, and `SQLSpecRateLimitStore` while cutting `-1,100` to `-1,350` LOC via declarative `AdapterLitestarStore` templates and `_DialectSpec` (Stream 4)[^ch-spec][^sqlspec-audit].

In `src/py/vertebra/framework/security/rate_limit.py`, modify ONLY `SQLSpecRateLimitStore`; do not touch `MemoryRateLimitStore`, `RedisRateLimitStore`, or `ValkeyRateLimitStore` (owned by `ch07`).

## Bounded Read Manifest

- `../spec.md` — Stream 4 requirements and zero-breaking-change invariants[^ch-spec].
- `src/py/vertebra/extensions/sqlspec/store.py` — Inspect dialect SQL dispatch and `_fn_accepts_session_kwargs` (already `@lru_cache`d)[^sqlspec-store].
- `src/py/vertebra/extensions/sqlspec/litestar.py` & `adapters/*/litestar.py` — Inspect repeated CRUD/DDL SQL builders and per-call `pg_table_ref` validation[^sqlspec-litestar].
- `src/py/vertebra/framework/security/rate_limit.py::SQLSpecRateLimitStore` — Inspect `_upsert_sql`, `_purge_sql`, `_hit_sync`, and `_hit_async`[^sec-ratelimit].

## Contracts & Edge Cases

- **Data-driven `_DialectSpec` in `store.py`**: Represent per-dialect SQL templates, placeholder syntax, DDL, and upsert semantics as frozen `_DialectSpec` entries; pre-format table-bound SQL strings once in `__init__` after validating identifiers. Note `src/py/vertebra/extensions/sqlspec/store.py::_fn_accepts_session_kwargs` already uses `@functools.lru_cache` and may optionally delegate to `driver/_helpers.py` / `_callable_accepts_param` for debloat[^sqlspec-store].
- **Declarative `AdapterLitestarStore` (`litestar.py`, 12 `adapters/*/litestar.py`)**: Factor shared `get`, `set`, `delete`, `delete_all`, `delete_expired`, and `create_table` execution into `AdapterLitestarStore` driven by declarative dialect SQL templates formatted once in `__init__` (eliminating per-call `pg_table_ref` / identifier re-validation)[^sqlspec-litestar][^sqlspec-audit]. Keep every adapter store class name, signature, and public export identical.
- **`src/py/vertebra/framework/security/rate_limit.py::SQLSpecRateLimitStore`**: Pre-format `_ddl_sql`, `_upsert_sql_cached`, and `_purge_sql_cached` once in `__init__` (storing them in `__slots__`) and switch `_hit_sync`/`_hit_async` from `driver.select_one(...)` + `_extract_count(row)` to `driver.select_value(...)` (avoiding dict/row wrapper allocation per rate-limit hit)[^sec-ratelimit]. Keep `_upsert_sql()` and `_purge_sql()` methods returning the cached strings if any test calls them directly.

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| All 12 Litestar session stores CRUD, TTL expiry & DDL | `test_stacks.py` | Each adapter store creates tables, gets/sets/expires/deletes sessions using pre-formatted SQL without re-validating table identifiers per call |
| `SQLSpecStore` multi-dialect CRUD & `provide_session` signature detection | `test_stacks.py` | Pre-formatted dialect queries execute identically with zero per-call `inspect.signature()` overhead |
| `SQLSpecRateLimitStore` sync/async fixed-window upsert & purge | `test_rate_limit.py` | `hit()` uses pre-formatted SQL and `select_value`, enforces window limits/rollover, and `purge_expired()` removes stale rows |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/store.py src/py/vertebra/extensions/sqlspec/litestar.py src/py/vertebra/extensions/sqlspec/adapters/*/litestar.py src/py/vertebra/framework/security/rate_limit.py && \
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/store.py src/py/vertebra/extensions/sqlspec/litestar.py src/py/vertebra/framework/security/rate_limit.py && \
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_stacks.py src/py/tests/unit/framework/security/test_rate_limit.py -q --tb=short
```

## Acceptance Criteria

- [ ] `store.py` uses `_DialectSpec` with `__init__`-pre-formatted SQL and cached session-kwarg detection.
- [ ] `litestar.py` and all 12 `adapters/*/litestar.py` share declarative `AdapterLitestarStore` templates pre-formatted in `__init__`.
- [ ] `SQLSpecRateLimitStore` pre-formats SQL in `__init__` and uses `select_value` on hit paths.
- [ ] Scoped `ruff`, `mypy`, and `pytest` exit 0 with `-1,100` to `-1,350` LOC removed across Stream 4.

[^ch-spec]: `../spec.md`
[^sqlspec-audit]: `../../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md`
[^sqlspec-store]: `src/py/vertebra/extensions/sqlspec/store.py`
[^sqlspec-litestar]: `src/py/vertebra/extensions/sqlspec/litestar.py`
[^sec-ratelimit]: `src/py/vertebra/framework/security/rate_limit.py::SQLSpecRateLimitStore`
