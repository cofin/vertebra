---
type: Task
id: "ch06:t29"
chapter_id: ch06-sqlspec-adapters
title: "Issue #414 (part 5): Implement DataFusion events, Litestar store, and schema reconciler"
description: "Create adapters/datafusion/events.py (DataFusionEventQueueStore), adapters/datafusion/litestar.py (DataFusionLitestarStore), and adapters/datafusion/reconcile.py with postgres-parsed SchemaTarget DDL and unit tests in test_datafusion_adk_events.py."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t28"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/events.py:1-133"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/litestar.py:1-172"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/reconcile.py:1-20"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/litestar.py
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/reconcile.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py
estimated_loc: 235
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: bq-events
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/events.py::BigQueryEventQueueStore"
    title: "Reference index-free analytical event queue store"
  - id: duckdb-reconcile
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/duckdb/reconcile.py"
    title: "Reference adapter schema reconciler"
tags:
  - sqlspec
  - datafusion
  - events
  - litestar
  - reconcile
---

## Objective & Scope Boundary

Create `events.py`, `litestar.py`, and `reconcile.py` under `src/py/vertebra/extensions/sqlspec/adapters/datafusion/`, and create `src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py` for `#414`. Keep `litestar.py` free of top-level `litestar` imports, and pass `dialect="postgres"` to `SchemaTarget.from_ddl(...)` because SQLGlot rejects `dialect="datafusion"`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/events.py:1-133` — index-free `BaseEventQueueStore` pattern.
- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/litestar.py:1-172` — index-free `AdapterLitestarStore` pattern.
- `src/py/vertebra/extensions/sqlspec/adapters/duckdb/reconcile.py:1-20` — `AdapterReconcilerSpec` + `make_adapter_reconciler`.

## Symbol & Signature Contracts

- **`DataFusionEventQueueStore(BaseEventQueueStore[Any])`** (`events.py`):
  - `adapter_name = "vertebra_datafusion"`, `dialect: ClassVar[str] = "datafusion"`.
  - `_column_types()` -> `("VARCHAR", "VARCHAR", "TIMESTAMP")`; `_string_type(n)` -> `"VARCHAR"`; `_integer_type()` -> `"INTEGER"`; `_timestamp_default()` -> `"CURRENT_TIMESTAMP"`; `_index_ddl()` -> `None`; `companion_index_statement()` -> `None`; `get_companion_indexes()` -> `[]`.
  - `_schema_target()` builds `SchemaTarget.from_ddl(bare_table, self.create_statements()[0], schema=schema, dialect="postgres")`; `downgrade_drops()` returns `[DropStatement(f"DROP TABLE IF EXISTS {self.table_name}")]`.
- **`DataFusionLitestarStore(AdapterLitestarStore)`** (`litestar.py`):
  - `adapter_name = "vertebra_datafusion"`, `_dialect: ClassVar[str] = "datafusion"`, `_commit_after_write = False`, `_create_uses_script = False`, `_check_expiry_in_python = True`, `_log_writes = False`.
  - DDL: `CREATE TABLE IF NOT EXISTS {table_ref} (session_id VARCHAR NOT NULL, data BYTEA NOT NULL, expires_at TIMESTAMP, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)`.
  - `get_companion_indexes()` -> `[]`, `_drop_table_sql()` -> `[f"DROP TABLE IF EXISTS {table_ref}"]`, `_schema_target()` parses with `dialect="postgres"`, `_is_table_missing` delegates to `is_datafusion_table_missing`, `_get_query`/`_renew_query`/`_set_query`/`_delete_query`/`_delete_all_query`/`_exists_query`/`_expires_in_query`/`_delete_expired_query` use `$1..$n` placeholders.
- **`reconcile.py`**:
  - Export `reconcile`, `downgrade`, and `down = downgrade` built via `make_adapter_reconciler(AdapterReconcilerSpec(label="DataFusion", supported_adapters=frozenset({"datafusion", "vertebra_datafusion"}), litestar_module="vertebra.extensions.sqlspec.adapters.datafusion.litestar", litestar_class="DataFusionLitestarStore", events_module="vertebra.extensions.sqlspec.adapters.datafusion.events", events_class="DataFusionEventQueueStore", fallback_extension_name="datafusion"), module_name=__name__)`.

## Edge Cases & Error Semantics

- Validate table names via `MAX_TABLE_NAME_LENGTH` and `VALID_TABLE_NAME_PATTERN` (up to `schema.table` 2-part names).
- Ensure `reconcile.py` never imports `adk` or `google.adk` at module import time.

## Public-Seam Test Blueprint

- Create `src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py` verifying `DataFusionEventQueueStore` DDL/drops (no secondary indexes), `DataFusionLitestarStore` DDL/queries/`CompanionIndex == []`, and `reconcile`/`downgrade` hooks (including real table creation on `DataFusionEngine`).

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/datafusion/events.py src/py/vertebra/extensions/sqlspec/adapters/datafusion/litestar.py src/py/vertebra/extensions/sqlspec/adapters/datafusion/reconcile.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/datafusion/events.py src/py/vertebra/extensions/sqlspec/adapters/datafusion/litestar.py src/py/vertebra/extensions/sqlspec/adapters/datafusion/reconcile.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/datafusion/events.py src/py/vertebra/extensions/sqlspec/adapters/datafusion/litestar.py src/py/vertebra/extensions/sqlspec/adapters/datafusion/reconcile.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [x] `DataFusionEventQueueStore`, `DataFusionLitestarStore`, and `reconcile.py` pass `SchemaTarget`, `DropStatement`, and `MigrationContext` checks.
- [x] `ruff`, `mypy`, and `test_datafusion_adk_events.py` pass with zero errors.

## Notes & Discoveries

- DataFusion 55 `MemTable` maps `VARCHAR` to `Utf8View` while `param_values` binds `Utf8`; `INSERT` and `UPDATE` statements cast positional binds (`CAST($n AS VARCHAR/BYTEA/TIMESTAMP)`) so subsequent `WHERE`/`LIKE`/`UPDATE`/`DELETE` predicates execute cleanly.
- DataFusion lacks `ON CONFLICT` and `MERGE` on `MemTable`, so `DataFusionLitestarStore.set` / `_set_sync` uses delete-then-insert with `_commit_after_write = False`.
