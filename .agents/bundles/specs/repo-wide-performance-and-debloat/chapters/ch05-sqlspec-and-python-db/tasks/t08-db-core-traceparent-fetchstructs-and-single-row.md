---
type: Task
id: "ch05:t08"
chapter_id: ch05-sqlspec-and-python-db
title: "Optimize Python db core: OTel traceparent opt-in, native fetch_structs, single-row hydration, and async lease offload"
description: "Stop default OTel traceparent SQL string mutation busting PG prepared statements, wire select(schema_type=T) to native fetch_structs on PG/SQLite/DuckDB (+30-50%), avoid full-result hydration in select_one/select_one_or_none, offload sync brokers in _acquire_broker_lease_async, and preserve ch01:t06 ContextVar _PGSessionState accessors (net ~-450 LOC)."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch05-sqlspec-and-python-db/spec.md
  - src/py/vertebra/db/driver/_common.py
  - src/py/vertebra/db/driver/_sync.py
  - src/py/vertebra/db/driver/_async.py
  - src/py/vertebra/db/adapters/postgres/driver.py
  - src/py/vertebra/db/adapters/sqlite/driver.py
  - src/py/vertebra/db/adapters/duckdb/driver.py
files:
  - src/py/vertebra/db/driver/_common.py
  - src/py/vertebra/db/driver/_sync.py
  - src/py/vertebra/db/driver/_async.py
  - src/py/vertebra/db/adapters/postgres/driver.py
  - src/py/vertebra/db/adapters/sqlite/driver.py
  - src/py/vertebra/db/adapters/duckdb/driver.py
tests:
  - src/py/tests/unit/db/driver/test_contracts.py
  - src/py/tests/unit/db/driver/test_lease.py
  - src/py/tests/unit/db/adapters/postgres/test_driver.py
  - src/py/tests/unit/db/adapters/postgres/test_single_call.py
  - src/py/tests/unit/db/adapters/postgres/test_adapters.py
  - src/py/tests/unit/db/adapters/sqlite/test_driver.py
  - src/py/tests/unit/db/adapters/duckdb/test_driver.py
estimated_loc: 600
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
    title: "Chapter 05 specification and Python db core contracts"
  - id: repo-audit
    resource: ../../../research/repo-wide-performance-and-debloat_20261219.md
    title: "Python db layer OTel traceparent and fetch_structs audit"
  - id: db-common
    resource: repo:src/py/vertebra/db/driver/_common.py::CommonDriverMixin
    title: "CommonDriverMixin._annotate_sql and _acquire_broker_lease_async"
  - id: db-sync
    resource: repo:src/py/vertebra/db/driver/_sync.py::SyncDatabaseDriver
    title: "SyncDatabaseDriver select, select_one, and select_one_or_none"
  - id: db-async
    resource: repo:src/py/vertebra/db/driver/_async.py::AsyncDatabaseDriver
    title: "AsyncDatabaseDriver select, select_one, and select_one_or_none"
  - id: db-pg
    resource: repo:src/py/vertebra/db/adapters/postgres/driver.py
    title: "PostgreSQL driver _single_call, select, and fetch_structs"
  - id: db-duckdb
    resource: repo:src/py/vertebra/db/adapters/duckdb/driver.py
    title: "DuckDB driver select and fetch_structs"
  - id: db-sqlite
    resource: repo:src/py/vertebra/db/adapters/sqlite/driver.py
    title: "SQLite driver fetch_structs"
tags:
  - performance
  - database
  - postgres
  - sqlite
  - duckdb
  - python
---

# Optimize DB Core Tracing, fetch_structs, and Hydration

## Objective & Scope Boundary

Eliminate PostgreSQL prepared-statement cache thrashing from default OTel SQL comment mutation, wire `select(..., schema_type=T)` to native Rust `fetch_structs` on PostgreSQL, SQLite, and DuckDB (+30–50%), hydrate only the first row in `select_one`/`select_one_or_none`, and prevent sync brokers from blocking the asyncio event loop in `_acquire_broker_lease_async`[^ch-spec][^repo-audit].

Changes stay strictly inside `db/driver/{_common,_sync,_async}.py` and `db/adapters/{postgres,sqlite,duckdb}/driver.py`. Do not modify `db/rls.py`, `db/registry.py`, `db/arrow.py`, or other engine drivers.

## Bounded Read Manifest

- `../spec.md` — Shared contracts for `_annotate_sql` opt-in, native `fetch_structs` routing, and `ch01:t06` `_PGSessionState` preservation[^ch-spec].
- `src/py/vertebra/db/driver/_common.py` — Inspect `CommonDriverMixin._acquire_broker_lease_async` and `CommonDriverMixin._annotate_sql`[^db-common].
- `src/py/vertebra/db/driver/_sync.py` & `src/py/vertebra/db/driver/_async.py` — Inspect `SyncDatabaseDriver.{select,select_one,select_one_or_none}` and `AsyncDatabaseDriver.{select,select_one,select_one_or_none}`[^db-sync][^db-async].
- `src/py/vertebra/db/adapters/postgres/driver.py` — Inspect `SyncPostgreSQLDriver.{select,_single_call}`, `AsyncPostgreSQLDriver.{select,_single_call}`, and `ch01:t06`'s `ContextVar`-backed `_PGSessionState` accessors[^db-pg].
- `src/py/vertebra/db/adapters/{sqlite,duckdb}/driver.py` — Inspect `fetch_structs`, `select`, `select_one`, and `select_one_or_none`[^db-sqlite][^db-duckdb].

## Contracts & Edge Cases

- **`ch01:t06` `ContextVar` `_PGSessionState` preservation (`src/py/vertebra/db/adapters/postgres/driver.py`)**: Preserve `ch01:t06`'s `ContextVar`-backed `_PGSessionState` accessors on `SyncPostgreSQLDriver` and `AsyncPostgreSQLDriver` (`_in_transaction`, `_tx_conn`, `_tx_owns_conn`, `_tenant_conn`, `_active_client`, `_savepoint_tokens`, `_next_savepoint_token`, `_session_context`); never revert per-task state properties back to shared mutable instance attributes during driver refactoring[^db-pg].
- **Cache-safe OTel `traceparent` annotation (`src/py/vertebra/db/driver/_common.py::CommonDriverMixin._annotate_sql`, `src/py/vertebra/db/adapters/postgres/driver.py::SyncPostgreSQLDriver._single_call`)**: Change `CommonDriverMixin._annotate_sql(sql: str, *, propagate_trace: bool = False) -> str` so SQL strings are NOT mutated per-span by default (preserving 100% PostgreSQL server/client prepared-statement cache reuse when OTel `TraceContext.current()` is active)[^db-common][^db-pg]. Callers explicitly passing `propagate_trace=True` continue receiving `f"{sql} /*traceparent='{ctx.format()}'*/"`. Update `src/py/tests/unit/db/adapters/postgres/test_adapters.py::test_single_call_value_options_not_found_and_trace_comment` to verify both default cache-preserving SQL AND explicit `propagate_trace=True` annotation.
- **Native `fetch_structs` in `select(..., schema_type=T)`**: On PostgreSQL (`src/py/vertebra/db/adapters/postgres/driver.py::SyncPostgreSQLDriver.select` + async), DuckDB (`src/py/vertebra/db/adapters/duckdb/driver.py::SyncDuckDBDriver.select` + async), and SQLite (`src/py/vertebra/db/adapters/sqlite/driver.py` + `_sync.py`/`_async.py`), when `isinstance(schema_type, type) and issubclass(schema_type, msgspec.Struct)` (and the driver provides `fetch_structs`), dispatch directly to `self.fetch_structs(sql, parameters, schema_type, **kwargs)` instead of fetching Python tuple rows and hydrating in Python[^ch-spec][^db-pg][^db-duckdb][^db-sqlite]. Fall back to `hydrate_rows` for non-`msgspec.Struct` types (dataclasses, Pydantic, TypedDict, `dict`, custom callables) or when a native `fetch_structs` raises `TypeError` for unsupported kwargs/schema shapes.
- **Single-row hydration in `select_one` / `select_one_or_none` (`_sync.py`, `_async.py`, `postgres/driver.py`, `sqlite/driver.py`)**: Stop calling `self.select(...)` (which hydrates every returned row before taking `rows[0]`). Instead fetch raw rows (or first row when cursor/single-row helper exists) and hydrate ONLY `(rows[0],)` via `hydrate_rows` (or native single-row hydration), raising `NotFoundError` when empty for `select_one` and returning `None` for `select_one_or_none`[^db-sync][^db-async].
- **Non-blocking `_acquire_broker_lease_async` (`src/py/vertebra/db/driver/_common.py::CommonDriverMixin._acquire_broker_lease_async`)**: When `kind` is `_BROKER_SYNC_TRANSPORT` or `_BROKER_SYNC_SOURCE`, offload `self._acquire_broker_lease(wait_ms, bind_key_hash)` via `await run_sync(self._acquire_broker_lease, wait_ms, bind_key_hash)` instead of calling it synchronously on the event loop[^db-common]. Consolidate duplicated driver helper boilerplate across `_common.py`, `_sync.py`, `_async.py`, and the 3 engine drivers.

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| OTel `TraceContext` active with default vs explicit `propagate_trace=True` | `postgres/test_adapters.py`, `postgres/test_single_call.py` | Default query keeps SQL text unmodified (prepared-statement cache hit); `propagate_trace=True` appends `/*traceparent='...'*/` |
| `select(..., schema_type=MyStruct)` on PG, SQLite, DuckDB | `postgres/test_driver.py`, `sqlite/test_driver.py`, `duckdb/test_driver.py` | Routes to native `fetch_structs` for `msgspec.Struct` subclasses and falls back cleanly for dataclasses/`dict` |
| `select_one`/`select_one_or_none` on multi-row result | `db/driver/test_contracts.py` | Hydrates exactly 1 row (`hydrate_rows` called with 1-tuple) rather than hydrating all N rows |
| Sync broker attached to async driver | `db/driver/test_lease.py` | `_acquire_broker_lease_async` offloads blocking sync acquire via `run_sync` without stalling concurrent event-loop tasks |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/driver/_common.py src/py/vertebra/db/driver/_sync.py src/py/vertebra/db/driver/_async.py src/py/vertebra/db/adapters/postgres/driver.py src/py/vertebra/db/adapters/sqlite/driver.py src/py/vertebra/db/adapters/duckdb/driver.py && \
uv run --no-sync mypy src/py/vertebra/db/driver/_common.py src/py/vertebra/db/driver/_sync.py src/py/vertebra/db/driver/_async.py src/py/vertebra/db/adapters/postgres/driver.py src/py/vertebra/db/adapters/sqlite/driver.py src/py/vertebra/db/adapters/duckdb/driver.py && \
uv run --no-sync pytest src/py/tests/unit/db/driver/test_contracts.py src/py/tests/unit/db/driver/test_lease.py src/py/tests/unit/db/adapters/postgres/test_driver.py src/py/tests/unit/db/adapters/postgres/test_single_call.py src/py/tests/unit/db/adapters/postgres/test_adapters.py src/py/tests/unit/db/adapters/sqlite/test_driver.py src/py/tests/unit/db/adapters/duckdb/test_driver.py -q --tb=short
```

## Acceptance Criteria

- [ ] `_annotate_sql` defaults to `propagate_trace=False` so OTel tracing does not bust PostgreSQL prepared statements, while explicit `propagate_trace=True` still appends the comment.
- [ ] `select(..., schema_type=T)` routes `msgspec.Struct` targets to native `fetch_structs` on PG, SQLite, and DuckDB.
- [ ] `select_one` and `select_one_or_none` hydrate at most one row instead of the full result set.
- [ ] `_acquire_broker_lease_async` offloads sync broker acquires via `run_sync`, and `SyncPostgreSQLDriver`/`AsyncPostgreSQLDriver` preserve `ch01:t06`'s `ContextVar`-backed `_PGSessionState` accessors.
- [ ] Scoped `ruff`, `mypy`, and `pytest` exit 0.

[^ch-spec]: `../spec.md`
[^repo-audit]: `../../../research/repo-wide-performance-and-debloat_20261219.md`
[^db-common]: `src/py/vertebra/db/driver/_common.py::CommonDriverMixin`
[^db-sync]: `src/py/vertebra/db/driver/_sync.py::SyncDatabaseDriver`
[^db-async]: `src/py/vertebra/db/driver/_async.py::AsyncDatabaseDriver`
[^db-pg]: `src/py/vertebra/db/adapters/postgres/driver.py`
[^db-duckdb]: `src/py/vertebra/db/adapters/duckdb/driver.py`
[^db-sqlite]: `src/py/vertebra/db/adapters/sqlite/driver.py`
