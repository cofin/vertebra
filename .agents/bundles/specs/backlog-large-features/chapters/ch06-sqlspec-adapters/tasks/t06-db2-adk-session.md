---
type: Task
id: "ch06:t06"
chapter_id: ch06-sqlspec-adapters
title: "Issue #409 (part 6): Implement Db2 ADK common helpers and session stores"
description: "Create adapters/db2/adk/__init__.py, adapters/db2/adk/_common.py, and adapters/db2/adk/session.py implementing DB2ADKConfig, DB2SyncADKStore, and DB2AsyncADKStore."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t05"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adk/_common.py:62-170"
  - "src/py/vertebra/extensions/sqlspec/adk/session.py:52-90"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/_common.py:1-120"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/session.py:1-100"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/db2/adk/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/db2/adk/_common.py
  - src/py/vertebra/extensions/sqlspec/adapters/db2/adk/session.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py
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
  - db2
  - adk
  - session
---

## Objective & Scope Boundary

Create `adk/__init__.py`, `adk/_common.py`, and `adk/session.py` under `src/py/vertebra/extensions/sqlspec/adapters/db2/`, and extend `src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py` for `#409`. Defer `google-adk` imports via `ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")` under `if not TYPE_CHECKING:`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adk/_common.py:62-170` — `ADKSQLDialect`, `WriteStatement`, `WriteThenSelectStatements`, `adk_settings`.
- `src/py/vertebra/extensions/sqlspec/adk/session.py:52-90` — `_ADKSessionStoreCore` hooks.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/_common.py:1-120` — codec resolution and index inspection helpers.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/session.py:1-100` — `_MSSQLADKSessionSQLMixin` structure.

## Symbol & Signature Contracts

- **`adk/_common.py`**:
  - `DB2_ADK_DIALECT: Final = ADKSQLDialect("qmark", limit_style="offset_fetch")`
  - `DB2_ADK_EXTENSION_OPTIONS: Final[frozenset[str]] = frozenset({"memory_retention_days"})`
  - `JSON_COLUMN_TYPE: Final[str] = "CLOB(1M)"`
  - Helpers: `resolve_db2_json_codecs(config)`, `existing_index_names_sync(driver, index_specs)`, `existing_index_names_async(driver, index_specs)`, `missing_index_ddls(index_specs, existing)`.
- **`adk/session.py`**:
  - `_DB2ADKSessionSQLMixin(_ADKSessionStoreCore)`: builds Db2 DDL (`VARCHAR(128)`, `CLOB(1M)`, `TIMESTAMP`, `DEFAULT CURRENT TIMESTAMP`, `FOREIGN KEY ... ON DELETE CASCADE`), `WriteThenSelectStatements` / `WriteStatement` plans for session create, update, state merge, and event append, `DB2_ADK_DIALECT` pagination (`OFFSET ? ROWS FETCH NEXT ? ROWS ONLY`), and missing-table handling via `is_db2_table_missing`.
  - `DB2SyncADKStore(_DB2ADKSessionSQLMixin, AdapterSyncADKStore)` and `DB2AsyncADKStore(_DB2ADKSessionSQLMixin, AdapterAsyncADKStore)` (unsubscripted bases; type `config: "DB2SyncConfig"` / `config: "DB2AsyncConfig"` in `__init__`).
- **`adk/__init__.py`**:
  - `DB2ADKConfig(ADKConfig, total=False)` and exports for `DB2SyncADKStore` and `DB2AsyncADKStore` only. `ch06:t07` adds the memory store exports and `ch06:t08` adds the artifact store exports to this file.

## Edge Cases & Error Semantics

- Use catalog-folded uppercase identifiers via `split_db2_table_name` when comparing against `data_dictionary.get_indexes()` results.
- Return `None` / `[]` cleanly when ADK tables are absent (`is_db2_table_missing`).

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py` testing `DB2SyncADKStore` and `DB2AsyncADKStore` DDL creation, session creation/get/list/delete, `append_event_and_update_state`, and missing-table behavior.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/db2/adk/__init__.py src/py/vertebra/extensions/sqlspec/adapters/db2/adk/_common.py src/py/vertebra/extensions/sqlspec/adapters/db2/adk/session.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/db2/adk/__init__.py src/py/vertebra/extensions/sqlspec/adapters/db2/adk/_common.py src/py/vertebra/extensions/sqlspec/adapters/db2/adk/session.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/db2/adk/__init__.py src/py/vertebra/extensions/sqlspec/adapters/db2/adk/_common.py src/py/vertebra/extensions/sqlspec/adapters/db2/adk/session.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [x] `DB2SyncADKStore` and `DB2AsyncADKStore` execute ADK session and event operations with Db2 DDL and `OFFSET ... FETCH NEXT` pagination.
- [x] `ruff`, `mypy`, and `test_db2_adk_events.py` pass with zero errors.

## Notes & Discoveries

None yet.
