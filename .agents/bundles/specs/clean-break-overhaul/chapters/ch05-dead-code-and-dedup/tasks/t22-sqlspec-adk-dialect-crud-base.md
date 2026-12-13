---
type: Task
id: "ch05:t22"
chapter_id: ch05-dead-code-and-dedup
title: "Add ADKSQLDialect CRUD SQL builders and default state-delta merges to sqlspec/_adk/"
description: "Introduce ADKSQLDialect and default dialect-parameterized session/memory CRUD SQL builders, drop-table lists, scope predicates, row decoders, and read-modify-upsert state-delta merges in extensions/sqlspec/_adk/{_exec,session,memory}.py."
worksheet_format: full
status: stable
state: in_progress
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlspec/_adk/_exec.py:1-120"
  - "src/py/vertebra/extensions/sqlspec/_adk/session.py:49-245"
  - "src/py/vertebra/extensions/sqlspec/_adk/memory.py:35-170"
  - "src/py/vertebra/extensions/sqlspec/adapters/postgres/adk/session.py:69-215"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/session.py:210-320"
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/adk/session.py:110-230"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/session.py:215-365"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/session.py:660-765"
files:
  - src/py/vertebra/extensions/sqlspec/_adk/_exec.py
  - src/py/vertebra/extensions/sqlspec/_adk/session.py
  - src/py/vertebra/extensions/sqlspec/_adk/memory.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_adk.py
estimated_loc: 240
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch05
claimed_at: 2026-12-13T05:21:00Z
commit: null
sources:
  - id: adk-exec
    resource: "repo:src/py/vertebra/extensions/sqlspec/_adk/_exec.py::_ADKAdapterHooksMixin"
    title: "Shared ADK execution hooks and helpers"
  - id: adk-session
    resource: "repo:src/py/vertebra/extensions/sqlspec/_adk/session.py::_ADKSessionStoreCore"
    title: "Shared ADK session store core"
  - id: adk-memory
    resource: "repo:src/py/vertebra/extensions/sqlspec/_adk/memory.py::_ADKMemoryStoreCore"
    title: "Shared ADK memory store core"
tags:
  - sqlspec
  - adk
  - deduplication
---

# ch05:t22 — Add `ADKSQLDialect` CRUD SQL Builders and Default State-Delta Merges to `sqlspec/_adk/`

## Objective & Scope Boundary

Add `ADKSQLDialect` and dialect-parameterized CRUD builders to `src/py/vertebra/extensions/sqlspec/_adk/{_exec,session,memory}.py`[^adk-exec][^adk-session][^adk-memory]. Cover drop-table statements, session and memory CRUD SQL, read-modify-upsert state-delta merges, memory scope `WHERE` clauses, and standard row decoders. This enables all 8 ADK adapters (`ch05:t23` through `ch05:t30`) to drop ~1,600 LOC of duplicated boilerplate.

Do not edit any adapter files under `adapters/*/adk/` in this task (`t23`–`t30` migrate each adapter in parallel in Step 2).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/_adk/_exec.py:1-120` — Shared ADK structs, parameter bindings, and `_ADKAdapterHooksMixin`.
- `src/py/vertebra/extensions/sqlspec/_adk/session.py:49-245` — `_ADKSessionStoreCore`, `AdapterSyncADKStore`, and `AdapterAsyncADKStore`.
- `src/py/vertebra/extensions/sqlspec/_adk/memory.py:35-170` — `_ADKMemoryStoreCore`, `AdapterSyncADKMemoryStore`, and `AdapterAsyncADKMemoryStore`.
- `src/py/vertebra/extensions/sqlspec/adapters/{postgres,mssql,oracle,bigquery}/adk/session.py` — Representative positional (`$n`, `?`), named (`:name`, `@name`), drop-table, T-SQL vs Oracle pagination, BigQuery partition-filter, and delta-merge patterns.

## Symbol & Signature Contracts

- **`src/py/vertebra/extensions/sqlspec/_adk/_exec.py`**:
  - Export `class ADKSQLDialect(msgspec.Struct, frozen=True)`:
    - `placeholder: Literal["qmark", "dollar", "colon", "at"]`
    - `named_params: bool = False` (true for `:name` Oracle and `@name` BigQuery/Spanner; false for positional `?` and `$n`)
    - `limit_style: Literal["limit_offset", "offset_fetch", "tsql_offset_fetch"] = "limit_offset"` (`"limit_offset"` for Postgres/SQLite/DuckDB/MySQL/BigQuery/Spanner; `"offset_fetch"` for Oracle optional `OFFSET` + `FETCH NEXT`; `"tsql_offset_fetch"` for MSSQL always-emit `OFFSET ? ROWS FETCH NEXT ? ROWS ONLY` whenever `limit` is set)
    - `drop_if_exists: bool = True`
    - `drop_semicolon: bool = False`
    - `metadata_key_column: str = "key"` (e.g., `` "`key`" `` on MySQL and BigQuery, `"[key]"` on MSSQL, `"key"` elsewhere; overridable per instance via `_metadata_key_column()`)
    - `delete_events_explicitly: bool = False` (for adapters without cascading FK deletes such as BigQuery/Spanner/DuckDB)
    - `delete_returning_clause: str = ""` (appended by `_delete_before_sql_and_params`, `_delete_by_session_sql_and_params`, and `_delete_older_than_sql_and_params`; DuckDB sets `" RETURNING 1 AS deleted"`)
    - `param(self, index: int, name: str) -> str`
    - `bind(self, pairs: Sequence[tuple[str, Any]]) -> tuple[Any, ...] | dict[str, Any]`
  - Export `build_memory_scope_where(dialect: ADKSQLDialect, app_name: str, user_id: str, scope_filter: Literal["all", "user", "app"], *, start_index: int = 1) -> tuple[str, list[tuple[str, Any]]]` producing `(where_sql, named_value_pairs)`.
- **`src/py/vertebra/extensions/sqlspec/_adk/session.py`**:
  - Add optional `ClassVar[ADKSQLDialect | None] = None` `_adk_dialect` and overridable hooks on `_ADKSessionStoreCore`:
    - `_quote_table(self, name: str) -> str`
    - `_render_drop_table_sql(self, table_name: str) -> str` (defaults to `f"DROP TABLE {'IF EXISTS ' if dialect.drop_if_exists else ''}{self._quote_table(table_name)}{';' if dialect.drop_semicolon else ''}"`; overridden by MSSQL with `drop_if_exists_sql(table_name)` and by Oracle with `plsql_ignore_missing(f"DROP TABLE {oracle_table_ref(table_name)}")`)
    - `_metadata_key_column(self) -> str` (defaults to `self._adk_dialect.metadata_key_column`; overridden by Spanner to dynamically return `` "`key`" `` for GoogleSQL and `'"key"'` for Spangres)
    - `_session_extra_where(self, *, table_kind: Literal["sessions", "events", "user_states"], include_lookup_window: bool = False) -> tuple[str, list[tuple[str, Any]]]` (defaults to `("", [])`; overridden by BigQuery to inject `partition_filter_clause("create_time" | "timestamp", require_filter=...)` and optional `lookup_window_days` `@window_start` predicate)
  - Provide default implementations on `_ADKSessionStoreCore` whenever `_adk_dialect is not None`:
    - `_drop_app_states_table_sql`, `_drop_user_states_table_sql`, `_drop_metadata_table_sql`, `_drop_tables_sql` (all delegating each table drop to `self._render_drop_table_sql(...)`)
    - `_get_session_sql_and_params` (appending `_session_extra_where(table_kind="sessions", include_lookup_window=True)`), `_list_sessions_sql_and_params` (appending `_session_extra_where(table_kind="sessions", include_lookup_window=True)`), `_delete_session_sqls_and_params` (appending `_session_extra_where(table_kind="events")` on events DELETE and `table_kind="sessions"` on sessions DELETE), `_delete_before_sql_and_params` (encoding `before` via `self._encode_session_timestamp(before)`, resolving `table_kind` from `table_name`, appending `_session_extra_where(table_kind=...)`, and appending `dialect.delete_returning_clause`)
    - `_get_app_state_sql_and_params`, `_get_user_state_sql_and_params`, `_get_metadata_sql_and_params` (using `self._metadata_key_column()`)
  - Provide default read-modify-upsert `_merge_app_state_delta_sync` / `_merge_app_state_delta_async` and `_merge_user_state_delta_sync` / `_merge_user_state_delta_async` on `AdapterSyncADKStore` / `AdapterAsyncADKStore` (reading existing state via `_select_state_with_driver_*`, merging `{**existing, **delta}`, and executing `_upsert_*_state_sql_and_params`). Adapters with atomic SQL JSONB merges (such as PostgreSQL) or `FOR UPDATE` locking (such as Oracle) override as needed.
- **`src/py/vertebra/extensions/sqlspec/_adk/memory.py`**:
  - Add optional `ClassVar[ADKSQLDialect | None] = None` `_adk_dialect` and overridable hooks on `_ADKMemoryStoreCore`:
    - `_quote_table(self, name: str) -> str`
    - `_render_drop_table_sql(self, table_name: str) -> str`
    - `_memory_extra_where(self) -> tuple[str, list[tuple[str, Any]]]` (defaults to `("", [])`; overridden by BigQuery to inject `partition_filter_clause("timestamp", require_filter=require_filter)`)
    - `_encode_memory_timestamp(self, dt: datetime) -> Any` (defaults to `return dt`; overridden by SQLite to `datetime_to_julian(dt)` and by DuckDB/BigQuery/Spanner to UTC ISO-8601 strings)
  - Provide default implementations when `_adk_dialect is not None` for `_drop_memory_table_sql` (returning `[self._render_drop_table_sql(self._memory_table)]`), `_build_memory_scope_where`, `_delete_by_session_sql_and_params` (appending `_memory_extra_where()` and `dialect.delete_returning_clause`), and `_delete_older_than_sql_and_params` (encoding `datetime.now(UTC) - timedelta(days=int(days))` via `self._encode_memory_timestamp(...)`, respecting `app_name` and `scope` optional filters, and appending `_memory_extra_where()` plus `dialect.delete_returning_clause`).

## Edge Cases & Error Semantics

- Leaving `_adk_dialect = None` preserves 100% backward behavior for adapters before they migrate in `t23`–`t30`.
- `list_sessions` with `limit == 0` returns `None` immediately (matching `normalize_session_list_options`).
- `limit_style="offset_fetch"` (Oracle) emits `OFFSET <p> ROWS` only when `offset > 0` and `FETCH NEXT <p> ROWS ONLY` when `limit is not None`.
- `limit_style="tsql_offset_fetch"` (MSSQL) ALWAYS emits `OFFSET <p> ROWS FETCH NEXT <p> ROWS ONLY` when `limit is not None` (including when `offset == 0`, because T-SQL rejects `FETCH NEXT` without a preceding `OFFSET`), and emits `OFFSET <p> ROWS` when `limit is None and offset > 0`.
- `build_memory_scope_where` handles `"all"` (`app_name = ... AND (user_id = ... OR scope = 'app')`), `"user"` (`app_name = ... AND user_id = ... AND scope = 'user'`), and `"app"` (`app_name = ... AND scope = 'app'`).

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/test_adk.py` with unit tests verifying:
  - `ADKSQLDialect` SQL and bind generation across `qmark`, `dollar`, `colon`, and `at` plus `limit_offset`, `offset_fetch` (Oracle optional OFFSET), and `tsql_offset_fetch` (MSSQL always-emit `OFFSET ? ROWS FETCH NEXT ? ROWS ONLY` when `offset == 0` and `limit` is set).
  - Default `_ADKSessionStoreCore` drop (including `_render_drop_table_sql` override), get, list (`limit=0`, pagination, `user_id=None`), delete (with and without explicit event delete), `delete_before` (with `_encode_session_timestamp` and `delete_returning_clause=" RETURNING 1 AS deleted"`), `_session_extra_where` hook injection, and app/user/metadata queries with static `metadata_key_column` and dynamic `_metadata_key_column()` override.
  - Default `_merge_app_state_delta_sync`/`async` and `_merge_user_state_delta_sync`/`async` read-modify-upsert round-trips.
  - Default `_ADKMemoryStoreCore` `build_memory_scope_where`, `delete_by_session`, and `delete_older_than` queries (including `_memory_extra_where()` partition-filter injection, `_encode_memory_timestamp()` override, and `delete_returning_clause=" RETURNING 1 AS deleted"`).

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/_adk/ src/py/tests/unit/extensions/sqlspec/test_adk.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/_adk/
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_adk.py -q --tb=short
```

## Acceptance Criteria

- [ ] `ADKSQLDialect` and default session/memory CRUD builders and delta-merge methods live in `extensions/sqlspec/_adk/`.
- [ ] All existing ADK tests continue passing with `_adk_dialect = None` until adapters migrate in `t23`–`t30`.
- [ ] `ruff`, `mypy`, and `test_adk.py` pass cleanly.

## Notes & Discoveries

Respect SQLSpec session option validation for every engine. Keep BigQuery and Spanner downgrade operations limited to sessions and events. Keep engine-specific server clocks, locks and SQLite trigger order.
