---
type: Task
id: "ch06:t21"
chapter_id: ch06-sqlspec-adapters
title: "Issue #413 (part 5): Implement Databricks events, Litestar store, and schema reconciler"
description: "Create adapters/databricks/events.py (DatabricksEventQueueStore), adapters/databricks/litestar.py (DatabricksLitestarStore), and adapters/databricks/reconcile.py with Delta Lake DDL and unit tests in test_databricks_adk_events.py."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t20"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/events.py:1-133"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/litestar.py:1-172"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/reconcile.py:1-62"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/litestar.py
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/reconcile.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py
estimated_loc: 230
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
  - id: bq-litestar
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/litestar.py::BigQueryLitestarStore"
    title: "Reference index-free analytical Litestar store"
tags:
  - sqlspec
  - databricks
  - events
  - litestar
  - reconcile
---

## Objective & Scope Boundary

Create `events.py`, `litestar.py`, and `reconcile.py` under `src/py/vertebra/extensions/sqlspec/adapters/databricks/`, and create `src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py` for `#413`. Keep `litestar.py` free of top-level `litestar` imports.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/events.py:1-133` — index-free analytical `BaseEventQueueStore` pattern.
- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/litestar.py:1-172` — index-free `AdapterLitestarStore` pattern.
- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/reconcile.py:1-62` — `AdapterReconcilerSpec` with 3-part qualification.

## Symbol & Signature Contracts

- **`DatabricksEventQueueStore(BaseEventQueueStore[Any])`** (`events.py`):
  - `adapter_name = "vertebra_databricks"`, `dialect: ClassVar[str] = "databricks"`.
  - `_column_types()` -> `("STRING", "STRING", "TIMESTAMP")`; `_string_type(n)` -> `"STRING"`; `_integer_type()` -> `"INT"`; `_timestamp_default()` -> `"CURRENT_TIMESTAMP()"`; `_index_ddl()` -> `None`; `companion_index_statement()` -> `None`; `get_companion_indexes()` -> `[]`.
  - DDL uses `CREATE TABLE IF NOT EXISTS {qualified_table} (...)`, supporting 3-part Unity Catalog names (`catalog.schema.table`), and `downgrade_drops()` returns `[DropStatement(f"DROP TABLE IF EXISTS {qualified_table}")]`.
- **`DatabricksLitestarStore(AdapterLitestarStore)`** (`litestar.py`):
  - `adapter_name = "vertebra_databricks"`, `_dialect: ClassVar[str] = "databricks"`, `_commit_after_write = False`, `_create_uses_script = False`, `_check_expiry_in_python = True`, `_log_writes = False`.
  - DDL: `CREATE TABLE IF NOT EXISTS {qualified_table} (session_id STRING NOT NULL PRIMARY KEY, data BINARY NOT NULL, expires_at TIMESTAMP)`.
  - `get_companion_indexes()` -> `[]`, `_drop_table_sql()` -> `[f"DROP TABLE IF EXISTS {qualified_table}"]`, `_set_query` uses Delta `MERGE INTO {table} t USING (SELECT ? AS session_id, UNHEX(?) AS data, ? AS expires_at) s ON t.session_id = s.session_id ...`, `_decode_binary` handles `bytes` and hex strings, `_is_table_missing` delegates to `is_databricks_table_missing`.
- **`reconcile.py`**:
  - Export `reconcile`, `downgrade`, and `down = downgrade` built via `make_adapter_reconciler(AdapterReconcilerSpec(label="Databricks", supported_adapters=frozenset({"databricks", "vertebra_databricks"}), litestar_module="vertebra.extensions.sqlspec.adapters.databricks.litestar", litestar_class="DatabricksLitestarStore", events_module="vertebra.extensions.sqlspec.adapters.databricks.events", events_class="DatabricksEventQueueStore", fallback_extension_name="databricks", adk_targets_sync=..., adk_targets_async=..., adk_store_drops=...), module_name=__name__)` (with 3-part Unity Catalog qualification matching `bigquery/reconcile.py`).

## Edge Cases & Error Semantics

- Support 1-part, 2-part (`schema.table`), and 3-part (`catalog.schema.table`) identifiers cleanly while rejecting `> 3` segments.
- Ensure `reconcile.py` never imports `adk` or `google.adk` at module import time.

## Public-Seam Test Blueprint

- Create `src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py` verifying `DatabricksEventQueueStore` Delta DDL/drops (no secondary indexes), `DatabricksLitestarStore` CRUD + hex/bytes decoding, and `reconcile`/`downgrade` hooks.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/databricks/events.py src/py/vertebra/extensions/sqlspec/adapters/databricks/litestar.py src/py/vertebra/extensions/sqlspec/adapters/databricks/reconcile.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/databricks/events.py src/py/vertebra/extensions/sqlspec/adapters/databricks/litestar.py src/py/vertebra/extensions/sqlspec/adapters/databricks/reconcile.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/databricks/events.py src/py/vertebra/extensions/sqlspec/adapters/databricks/litestar.py src/py/vertebra/extensions/sqlspec/adapters/databricks/reconcile.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [x] `DatabricksEventQueueStore`, `DatabricksLitestarStore`, and `reconcile.py` generate valid Delta Lake SQL and satisfy `SchemaTarget` / `DropStatement` contracts.
- [x] `ruff`, `mypy`, and `test_databricks_adk_events.py` pass with zero errors.

## Notes & Discoveries

None yet.
