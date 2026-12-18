---
type: Task
id: "ch06:t30"
chapter_id: ch06-sqlspec-adapters
title: "Issue #414 (part 6): Implement DataFusion ADK common helpers and session stores"
description: "Create adapters/datafusion/adk/__init__.py, adapters/datafusion/adk/_common.py, and adapters/datafusion/adk/session.py implementing DataFusionADKConfig, DataFusionSyncADKStore, and DataFusionAsyncADKStore."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t29"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adk/_common.py:62-170"
  - "src/py/vertebra/extensions/sqlspec/adk/session.py:52-90"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/_common.py:1-39"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/_common.py
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/session.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py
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
  - id: duckdb-adk-common
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/_common.py::DUCKDB_ADK_DIALECT"
    title: "Reference analytical ADK dialect constants"
tags:
  - sqlspec
  - datafusion
  - adk
  - session
---

## Objective & Scope Boundary

Create `adk/__init__.py`, `adk/_common.py`, and `adk/session.py` under `src/py/vertebra/extensions/sqlspec/adapters/datafusion/`, and extend `src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py` for `#414`. Guard `google-adk` imports via `ensure_module` under `if not TYPE_CHECKING:`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adk/_common.py:62-170` — `ADKSQLDialect`, `WriteStatement`, `WriteThenSelectStatements`.
- `src/py/vertebra/extensions/sqlspec/adk/session.py:52-90` — `_ADKSessionStoreCore` hooks.
- `src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/_common.py:1-39` — analytical ADK dialect layout.

## Symbol & Signature Contracts

- **`adk/_common.py`**:
  - `DATAFUSION_ADK_DIALECT: Final = ADKSQLDialect("dollar", limit_style="limit_offset", delete_events_explicitly=True)`
  - `DATAFUSION_ADK_EXTENSION_OPTIONS: Final[frozenset[str]] = frozenset({"memory_retention_days"})`
  - `resolve_datafusion_json_codecs(config)`, `drop_if_exists_sql(table_name)`.
- **`adk/session.py`**:
  - `_DataFusionADKSessionSQLMixin(_ADKSessionStoreCore)`: set `_commit_after_write: ClassVar[bool] = False` (because `DataFusionSyncDriver.commit()` / `DataFusionAsyncDriver.commit()` raise `DialectNotSupportedError`), DataFusion DDL (`VARCHAR`, `TIMESTAMP`, zero `CREATE INDEX` statements, no `FOREIGN KEY` constraints), `$1..$n` positional parameter SQL via `DATAFUSION_ADK_DIALECT`, and `is_datafusion_table_missing`.
  - `DataFusionSyncADKStore(_DataFusionADKSessionSQLMixin, AdapterSyncADKStore)` and `DataFusionAsyncADKStore(_DataFusionADKSessionSQLMixin, AdapterAsyncADKStore)` (unsubscripted bases; type `config: "DataFusionSyncConfig"` / `config: "DataFusionAsyncConfig"` in `__init__`).
- **`adk/__init__.py`**:
  - `DataFusionADKConfig(ADKConfig, total=False)` and exports for `DataFusionSyncADKStore`, `DataFusionAsyncADKStore`.

## Edge Cases & Error Semantics

- Pass `dialect="postgres"` whenever parsing DDL via `SchemaTarget.from_ddl` in `_schema_targets` / `_table_specs`.
- Return `None` / `[]` cleanly when tables do not exist (`is_datafusion_table_missing`).

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py` testing `DataFusionSyncADKStore` and `DataFusionAsyncADKStore` DDL creation, session creation/get/list/delete, `append_event_and_update_state`, and missing-table behavior.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/__init__.py src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/_common.py src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/session.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/__init__.py src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/_common.py src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/session.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/__init__.py src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/_common.py src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/session.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [x] `DataFusionSyncADKStore` and `DataFusionAsyncADKStore` implement ADK session/event persistence with DataFusion DDL and `$1` parameter syntax.
- [x] `ruff`, `mypy`, and `test_datafusion_adk_events.py` pass with zero errors.

## Notes & Discoveries

- DataFusion treats unquoted `KEY` as a reserved DDL keyword (`CREATE TABLE ... ("key" VARCHAR NOT NULL, ...)`), so `DATAFUSION_ADK_DIALECT` sets `metadata_key_column='"key"'`.
- `upsert_app_state`, `upsert_user_state`, `set_metadata`, and scoped state delta merges use delete-then-insert because DataFusion `MemTable` does not support `ON CONFLICT` or `MERGE`.
