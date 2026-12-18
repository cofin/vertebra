---
type: Task
id: "ch06:t14"
chapter_id: ch06-sqlspec-adapters
title: "Issue #411 (part 6): Implement Sybase ADK common helpers and session stores"
description: "Create adapters/sybase/adk/__init__.py, adapters/sybase/adk/_common.py, and adapters/sybase/adk/session.py implementing SybaseADKConfig, SybaseSyncADKStore, and SybaseAsyncADKStore."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t13"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adk/_common.py:62-170"
  - "src/py/vertebra/extensions/sqlspec/adk/session.py:52-90"
  - "src/py/vertebra/extensions/sqlspec/adk/session.py:249-277"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/_common.py:1-120"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/session.py:1-100"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/_common.py
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/session.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py
estimated_loc: 245
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: adk-session-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adk/session.py::_ADKSessionStoreCore"
    title: "Shared ADK session store core"
  - id: mssql-adk-session
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/session.py::MSSQLSyncADKStore"
    title: "Reference ADK session store implementation"
tags:
  - sqlspec
  - sybase
  - adk
  - session
---

## Objective & Scope Boundary

Create `adk/__init__.py`, `adk/_common.py`, and `adk/session.py` under `src/py/vertebra/extensions/sqlspec/adapters/sybase/`, and extend `src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py` for `#411`. Guard `google-adk` imports via `ensure_module` under `if not TYPE_CHECKING:`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adk/_common.py:62-170` — `ADKSQLDialect`, `WriteStatement`, `WriteThenSelectStatements`.
- `src/py/vertebra/extensions/sqlspec/adk/session.py:52-90` — `_ADKSessionStoreCore` hooks.
- `src/py/vertebra/extensions/sqlspec/adk/session.py:249-277` — `_list_sessions_sql_and_params`, the only shared hook that calls `ADKSQLDialect.pagination`.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/_common.py:1-120` — index inspection and JSON codec helpers.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/session.py:1-100` — session store mixin structure.

## Symbol & Signature Contracts

- **`adk/_common.py`**:
  - `SYBASE_ADK_DIALECT: Final = ADKSQLDialect("qmark", limit_style="limit_offset", metadata_key_column="[key]")`. ASE has no `LIMIT`, so Sybase code never calls `SYBASE_ADK_DIALECT.pagination(...)`; the session mixin overrides the one shared hook that does.
  - `SYBASE_ADK_EXTENSION_OPTIONS: Final[frozenset[str]] = frozenset({"memory_retention_days"})`
  - `JSON_COLUMN_TYPE: Final[str] = "TEXT"`
  - Helpers: `resolve_sybase_json_codecs(config)`, `drop_if_exists_sql(table_name)`, `existing_index_names_sync`, `existing_index_names_async`, `missing_index_ddls`.
- **`adk/session.py`**:
  - `_SybaseADKSessionSQLMixin(_ADKSessionStoreCore)`: ASE DDL (`VARCHAR(128)`, `TEXT`, `BIGDATETIME`, `DEFAULT ... NOT NULL`, explicit `NULL`, `IF OBJECT_ID(...) IS NULL EXECUTE(...)`), `GETUTCDATE()` timestamps, `WriteThenSelectStatements` / `WriteStatement` plans, and missing-table handling via `is_sybase_table_missing`.
  - `SybaseSyncADKStore(_SybaseADKSessionSQLMixin, AdapterSyncADKStore)` and `SybaseAsyncADKStore(_SybaseADKSessionSQLMixin, AdapterAsyncADKStore)` (unsubscripted bases; type `config: "SybaseSyncConfig"` / `config: "SybaseAsyncConfig"` in `__init__`).
- **`adk/__init__.py`**:
  - `SybaseADKConfig(ADKConfig, total=False)` and exports for `SybaseSyncADKStore`, `SybaseAsyncADKStore`.

## Edge Cases & Error Semantics

- Override `_list_sessions_sql_and_params` with the signature of `_ADKSessionStoreCore._list_sessions_sql_and_params`. It builds the same `SELECT ... WHERE ... ORDER BY {column} {direction}, id {direction}` text and, when `page_limit` is not `None`, appends ` ROWS LIMIT {int(page_limit)} OFFSET {int(page_offset)}` as integer literals (ASE 16.0 SP02 or later). It returns `None` when `page_limit == 0`.
- Event queries with a row cap use `SELECT TOP {int(limit)} ...` with an integer literal.
- Place `DEFAULT ...` before `NOT NULL` in every column definition.
- Return `None` / `[]` cleanly when ADK tables are absent (`is_sybase_table_missing`).

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py` testing `SybaseSyncADKStore` and `SybaseAsyncADKStore` DDL creation, session CRUD, `list_sessions` paging emitting `ROWS LIMIT n OFFSET m` and never `LIMIT ?`, `append_event_and_update_state`, and missing-table behavior.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/__init__.py src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/_common.py src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/session.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/__init__.py src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/_common.py src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/session.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/__init__.py src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/_common.py src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/session.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [x] `SybaseSyncADKStore` and `SybaseAsyncADKStore` implement ADK session/event persistence with valid ASE DDL and queries.
- [x] `ruff`, `mypy`, and `test_sybase_adk_events.py` pass with zero errors.

## Notes & Discoveries

None yet.
