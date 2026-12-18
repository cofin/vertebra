---
type: Task
id: "ch06:t05"
chapter_id: ch06-sqlspec-adapters
title: "Issue #409 (part 5): Implement Db2 events, Litestar store, and schema reconciler"
description: "Create adapters/db2/events.py (DB2EventQueueStore), adapters/db2/litestar.py (DB2LitestarStore), and adapters/db2/reconcile.py with catalog-checked DDL and unit tests in test_db2_adk_events.py."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t04"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/events.py:1-90"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/litestar.py:1-188"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/reconcile.py:1-20"
  - "src/py/vertebra/extensions/sqlspec/litestar.py:14-120"
  - "src/py/vertebra/extensions/sqlspec/reconcile.py:30-75"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/db2/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/db2/litestar.py
  - src/py/vertebra/extensions/sqlspec/adapters/db2/reconcile.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py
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
  - id: sqlspec-reconcile
    resource: "repo:src/py/vertebra/extensions/sqlspec/reconcile.py::make_adapter_reconciler"
    title: "Adapter schema reconciler factory"
tags:
  - sqlspec
  - db2
  - events
  - litestar
  - reconcile
---

## Objective & Scope Boundary

Create `events.py`, `litestar.py`, and `reconcile.py` under `src/py/vertebra/extensions/sqlspec/adapters/db2/`, and create `src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py` for `#409`. Keep `litestar.py` free of top-level `litestar` imports.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/mssql/events.py:1-90` — `BaseEventQueueStore` subclass structure.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/litestar.py:1-188` — `AdapterLitestarStore` subclass DDL, `CompanionIndex`, and `MERGE` query pattern.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/reconcile.py:1-20` — `AdapterReconcilerSpec` + `make_adapter_reconciler`.
- `src/py/vertebra/extensions/sqlspec/litestar.py:14-120` — `AdapterLitestarStore` lifecycle hooks.
- `src/py/vertebra/extensions/sqlspec/reconcile.py:30-75` — `AdapterReconcilerSpec` fields.

## Symbol & Signature Contracts

- **`DB2EventQueueStore(BaseEventQueueStore[Any])`** (`events.py`):
  - `adapter_name = "vertebra_db2"`, `dialect: ClassVar[str] = "db2"`.
  - `_column_types()` -> `("VARCHAR(2048)", "VARCHAR(1024)", "TIMESTAMP")`; `_string_type(n)` -> `f"VARCHAR({n})"`; `_integer_type()` -> `"INTEGER"`; `_timestamp_default()` -> `"CURRENT TIMESTAMP"`.
  - `_schema_target()` splits schema/table via `split_db2_table_name(self.table_name.upper())` and returns `SchemaTarget.from_ddl(..., dialect="db2")`, so `app.vtb_events` reports schema `APP` and table `VTB_EVENTS`.
  - `_index_existence_target()` returns `split_db2_table_name(self.table_name.upper())`.
  - `_wrap_drop_statement(self, statement: str) -> str` returns `f"BEGIN DECLARE CONTINUE HANDLER FOR SQLSTATE '42704' BEGIN END; EXECUTE IMMEDIATE '{escape_sql_literal(statement)}'; END"`. The inherited `downgrade_drops()` then returns one `DropStatement` whose text holds both `BEGIN` and `DROP TABLE` and never `DROP TABLE IF EXISTS`.
- **`DB2LitestarStore(AdapterLitestarStore)`** (`litestar.py`):
  - `adapter_name = "vertebra_db2"`, `_dialect: ClassVar[str] = "db2"`, `_reconcile_after_create_table = True`.
  - DDL: `CREATE TABLE {table} (session_id VARCHAR(255) NOT NULL PRIMARY KEY, data BLOB(10M) NOT NULL, expires_at TIMESTAMP, created_at TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP, updated_at TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP)` plus companion index `IX_<TABLE>_EXP` on `(expires_at)`, where `<TABLE>` is the upper-cased bare table name (`app.vtb_sessions` gives `IX_VTB_SESSIONS_EXP`). The schema target and `CompanionIndex` report the upper-cased schema and table (`APP`, `VTB_SESSIONS`), and the companion DDL starts with `CREATE INDEX IX_<TABLE>_EXP ON`.
  - `_drop_table_sql(self) -> list[str]` returns one statement: `f"BEGIN DECLARE CONTINUE HANDLER FOR SQLSTATE '42704' BEGIN END; EXECUTE IMMEDIATE 'DROP TABLE {escape_sql_literal(table_ref)}'; END"`.
  - Implement `get_companion_indexes()`, `_get_query`, `_renew_query`, `_set_query` (`MERGE INTO {table} AS target USING (VALUES (CAST(? AS VARCHAR(255)), CAST(? AS BLOB(10M)), CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP))) AS source ...`), `_delete_query`, `_delete_all_query`, `_exists_query`, `_expires_in_query`, `_delete_expired_query`, `_is_table_missing`, `_encode_expires_at`, and `_decode_expires_at`.
- **`reconcile.py`**:
  - Export `reconcile`, `downgrade`, and `down = downgrade` built via `make_adapter_reconciler(AdapterReconcilerSpec(label="DB2", supported_adapters=frozenset({"db2", "pydrda", "vertebra_db2"}), litestar_module="vertebra.extensions.sqlspec.adapters.db2.litestar", litestar_class="DB2LitestarStore", events_module="vertebra.extensions.sqlspec.adapters.db2.events", events_class="DB2EventQueueStore", fallback_extension_name="db2"), module_name=__name__)`.

## Edge Cases & Error Semantics

- Validate table names via `MAX_TABLE_NAME_LENGTH` and `VALID_TABLE_NAME_PATTERN` (at most `schema.table` 2-part names).
- Ensure `reconcile.py` does not import `adk` or `google.adk` at module import time.

## Public-Seam Test Blueprint

- Create `src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py` verifying:
  - `DB2EventQueueStore` schema targets, `_column_types()`, companion index checks, and `downgrade_drops()` (one `DropStatement` holding `BEGIN` and `DROP TABLE`).
  - `DB2LitestarStore` DDL, `CompanionIndex` metadata (`IX_VTB_SESSIONS_EXP` for `app.vtb_sessions`), `downgrade_drops()`, and `get`/`set`/`delete`/`delete_expired` SQL execution against sync/async connection doubles.
  - `reconcile` and `downgrade` with valid and mismatched `MigrationContext` inputs.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/db2/events.py src/py/vertebra/extensions/sqlspec/adapters/db2/litestar.py src/py/vertebra/extensions/sqlspec/adapters/db2/reconcile.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/db2/events.py src/py/vertebra/extensions/sqlspec/adapters/db2/litestar.py src/py/vertebra/extensions/sqlspec/adapters/db2/reconcile.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/db2/events.py src/py/vertebra/extensions/sqlspec/adapters/db2/litestar.py src/py/vertebra/extensions/sqlspec/adapters/db2/reconcile.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [x] `DB2EventQueueStore`, `DB2LitestarStore`, and `reconcile.py` generate valid Db2 DDL/DML and pass schema target and drop contracts.
- [x] `ruff`, `mypy`, and `test_db2_adk_events.py` pass with zero errors.

## Notes & Discoveries

None yet.
