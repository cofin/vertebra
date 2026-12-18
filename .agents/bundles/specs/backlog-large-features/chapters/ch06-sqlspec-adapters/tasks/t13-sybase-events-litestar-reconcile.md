---
type: Task
id: "ch06:t13"
chapter_id: ch06-sqlspec-adapters
title: "Issue #411 (part 5): Implement Sybase events, Litestar store, and schema reconciler"
description: "Create adapters/sybase/events.py (SybaseEventQueueStore), adapters/sybase/litestar.py (SybaseLitestarStore), and adapters/sybase/reconcile.py with ASE-compatible DDL and unit tests in test_sybase_adk_events.py."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t12"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/events.py:1-90"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/litestar.py:1-188"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/reconcile.py:1-20"
  - "src/py/vertebra/extensions/sqlspec/litestar.py:14-120"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/litestar.py
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/reconcile.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py
estimated_loc: 235
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: mssql-events
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/events.py::MSSQLEventQueueStore"
    title: "Reference SQLSpec event queue store"
  - id: adapter-litestar
    resource: "repo:src/py/vertebra/extensions/sqlspec/litestar.py::AdapterLitestarStore"
    title: "Shared Litestar store base"
tags:
  - sqlspec
  - sybase
  - events
  - litestar
  - reconcile
---

## Objective & Scope Boundary

Create `events.py`, `litestar.py`, and `reconcile.py` under `src/py/vertebra/extensions/sqlspec/adapters/sybase/`, and create `src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py` for `#411`. Keep `litestar.py` free of top-level `litestar` imports.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/mssql/events.py:1-90` — `BaseEventQueueStore` subclass structure.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/litestar.py:1-188` — `AdapterLitestarStore` subclass DDL and queries.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/reconcile.py:1-20` — `AdapterReconcilerSpec` + `make_adapter_reconciler`.
- `src/py/vertebra/extensions/sqlspec/litestar.py:14-120` — `AdapterLitestarStore` hooks.

## Symbol & Signature Contracts

- **`SybaseEventQueueStore(BaseEventQueueStore[Any])`** (`events.py`):
  - `adapter_name = "vertebra_sybase"`, `dialect: ClassVar[str] = "sybase"`.
  - `_column_types()` -> `("TEXT", "TEXT", "BIGDATETIME")`; `_string_type(n)` -> `"TEXT"` if `n >= 4000` else `f"VARCHAR({n})"`; `_integer_type()` -> `"INT"`; `_timestamp_default()` -> `"GETUTCDATE()"`.
  - ASE-compatible DDL placing `DEFAULT ...` before `NOT NULL` and explicit `NULL` for nullable columns, wrapped with `IF OBJECT_ID(...) IS NULL EXECUTE(...)` and `dbo.sysindexes` checks; `_schema_target()` parses unwrapped DDL with `dialect="sybase"`.
  - `_wrap_drop_statement(self, statement: str) -> str` returns `f"IF OBJECT_ID('{escape_sql_literal(sybase_table_ref(self.table_name))}') IS NOT NULL {statement}"`. The inherited `downgrade_drops()` then returns one `DropStatement` holding `IF OBJECT_ID` and `DROP TABLE` and never `DROP TABLE IF EXISTS`.
- **`SybaseLitestarStore(AdapterLitestarStore)`** (`litestar.py`):
  - `adapter_name = "vertebra_sybase"`, `_dialect: ClassVar[str] = "sybase"`, `_reconcile_after_create_table = True`.
  - DDL: `CREATE TABLE {table_ref} (session_id VARCHAR(255) NOT NULL PRIMARY KEY, data IMAGE NOT NULL, expires_at BIGDATETIME NULL, created_at BIGDATETIME DEFAULT GETUTCDATE() NOT NULL, updated_at BIGDATETIME DEFAULT GETUTCDATE() NOT NULL)` plus guarded `IX_<table_name>_expires_at` companion index (`dbo.sysindexes`). `app.vtb_sessions` gives companion name `IX_vtb_sessions_expires_at`, schema `app`, and table `vtb_sessions`. The companion DDL holds `dbo.sysindexes` and `CREATE INDEX IX_vtb_sessions_expires_at`, with no `WHERE` clause because ASE has no filtered indexes.
  - `_drop_table_sql(self) -> list[str]` returns `[f"IF OBJECT_ID('{escape_sql_literal(table_ref)}') IS NOT NULL DROP TABLE {table_ref}"]`.
  - Implement `_set_query` as one batch `IF EXISTS (SELECT 1 FROM {table_ref} WHERE session_id = ?) UPDATE {table_ref} SET data = ?, expires_at = ?, updated_at = GETUTCDATE() WHERE session_id = ? ELSE INSERT INTO {table_ref} (session_id, data, expires_at) VALUES (?, ?, ?)` (Sybase ASE lacks `MERGE`), `_get_query`, `_renew_query`, `_delete_query`, `_delete_all_query`, `_exists_query`, `_expires_in_query`, `_delete_expired_query`, `_is_table_missing`, `_encode_expires_at`, `_decode_expires_at`.
- **`reconcile.py`**:
  - Export `reconcile`, `downgrade`, and `down = downgrade` built via `make_adapter_reconciler(AdapterReconcilerSpec(label="Sybase", supported_adapters=frozenset({"sybase", "vertebra_sybase"}), litestar_module="vertebra.extensions.sqlspec.adapters.sybase.litestar", litestar_class="SybaseLitestarStore", events_module="vertebra.extensions.sqlspec.adapters.sybase.events", events_class="SybaseEventQueueStore", fallback_extension_name="sybase"), module_name=__name__)`.

## Edge Cases & Error Semantics

- Escape single quotes inside `EXECUTE('...')` guards using `escape_sql_literal` and validate table names up to 2 parts (`schema.table`).
- Ensure `reconcile.py` never imports `adk` or `google.adk` at module import time.

## Public-Seam Test Blueprint

- Create `src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py` verifying `SybaseEventQueueStore` DDL/drops/companion indexes, `SybaseLitestarStore` CRUD + `CompanionIndex`, and `reconcile`/`downgrade` context validation.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/sybase/events.py src/py/vertebra/extensions/sqlspec/adapters/sybase/litestar.py src/py/vertebra/extensions/sqlspec/adapters/sybase/reconcile.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/sybase/events.py src/py/vertebra/extensions/sqlspec/adapters/sybase/litestar.py src/py/vertebra/extensions/sqlspec/adapters/sybase/reconcile.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/sybase/events.py src/py/vertebra/extensions/sqlspec/adapters/sybase/litestar.py src/py/vertebra/extensions/sqlspec/adapters/sybase/reconcile.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [x] `SybaseEventQueueStore`, `SybaseLitestarStore`, and `reconcile.py` emit valid Sybase ASE DDL/DML and pass schema target and drop contracts.
- [x] `ruff`, `mypy`, and `test_sybase_adk_events.py` pass with zero errors.

## Notes & Discoveries

None yet.
