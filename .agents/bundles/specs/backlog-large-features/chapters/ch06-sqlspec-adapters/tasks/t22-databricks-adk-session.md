---
type: Task
id: "ch06:t22"
chapter_id: ch06-sqlspec-adapters
title: "Issue #413 (part 6): Implement Databricks ADK common helpers and session stores"
description: "Create adapters/databricks/adk/__init__.py, adapters/databricks/adk/_common.py, and adapters/databricks/adk/session.py implementing DatabricksADKConfig, DatabricksSyncADKStore, and DatabricksAsyncADKStore."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t21"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adk/_common.py:62-170"
  - "src/py/vertebra/extensions/sqlspec/adk/session.py:52-90"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/session.py:1-100"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/_common.py
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/session.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py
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
  - databricks
  - adk
  - session
---

## Objective & Scope Boundary

Create `adk/__init__.py`, `adk/_common.py`, and `adk/session.py` under `src/py/vertebra/extensions/sqlspec/adapters/databricks/`, and extend `src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py` for `#413`. Guard `google-adk` imports via `ensure_module` under `if not TYPE_CHECKING:`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adk/_common.py:62-170` — `ADKSQLDialect`, `WriteStatement`, `WriteThenSelectStatements`.
- `src/py/vertebra/extensions/sqlspec/adk/session.py:52-90` — `_ADKSessionStoreCore` hooks.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/session.py:1-100` — session store mixin structure.

## Symbol & Signature Contracts

- **`adk/_common.py`**:
  - `DATABRICKS_ADK_DIALECT: Final = ADKSQLDialect("qmark", limit_style="limit_offset", delete_events_explicitly=True)`
  - `DATABRICKS_ADK_EXTENSION_OPTIONS: Final[frozenset[str]] = frozenset({"artifact_storage_uri", "memory_retention_days"})`
  - `resolve_databricks_json_codecs(config)`, `drop_if_exists_sql(table_name)`.
- **`adk/session.py`**:
  - `_DatabricksADKSessionSQLMixin(_ADKSessionStoreCore)`: `_max_table_name_parts = 3`, Delta Lake DDL (`STRING`, `TIMESTAMP`, no secondary `CREATE INDEX` statements), `qualify_databricks_table` quoting, explicit event delete on session deletion (`delete_events_explicitly=True` because Delta Lake skips FKs), and `is_databricks_table_missing`.
  - `DatabricksSyncADKStore(_DatabricksADKSessionSQLMixin, AdapterSyncADKStore)` and `DatabricksAsyncADKStore(_DatabricksADKSessionSQLMixin, AdapterAsyncADKStore)` (unsubscripted bases; type `config: "DatabricksSyncConfig"` / `config: "DatabricksAsyncConfig"` in `__init__`).
- **`adk/__init__.py`**:
  - `DatabricksADKConfig(ADKConfig, total=False)` and exports for `DatabricksSyncADKStore`, `DatabricksAsyncADKStore`.

## Edge Cases & Error Semantics

- Support 3-part Unity Catalog table names (`catalog.schema.table`) in all ADK session and event queries.
- Return `None` / `[]` cleanly when tables do not exist (`is_databricks_table_missing`).

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py` verifying `DatabricksSyncADKStore` and `DatabricksAsyncADKStore` Delta DDL, session CRUD, `append_event_and_update_state`, and missing-table resilience.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/__init__.py src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/_common.py src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/session.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/__init__.py src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/_common.py src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/session.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/__init__.py src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/_common.py src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/session.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [x] `DatabricksSyncADKStore` and `DatabricksAsyncADKStore` implement ADK session/event persistence with Delta Lake DDL and 3-part Unity Catalog names.
- [x] `ruff`, `mypy`, and `test_databricks_adk_events.py` pass with zero errors.

## Notes & Discoveries

None yet.
