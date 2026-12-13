---
type: Task
id: "ch05:t24"
chapter_id: ch05-dead-code-and-dedup
title: "Deduplicate SQLite ADK session and memory CRUD"
description: "Configure _adk_dialect on _SQLiteADKSessionSQLMixin and _SQLiteADKMemorySQLMixin and remove duplicated table-drop, session CRUD, default state-delta merge, and memory delete/scope SQL builders."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch05:t22"
read_set:
  - "src/py/vertebra/extensions/sqlspec/_adk/session.py:49-180"
  - "src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/session.py:145-320"
  - "src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/session.py:528-617"
  - "src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/memory.py:130-260"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/session.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/memory.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py
estimated_loc: 130
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 822c3753
sources:
  - id: sqlite-adk-session
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/session.py::_SQLiteADKSessionSQLMixin"
    title: "SQLite ADK session store mixin"
  - id: sqlite-adk-memory
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/memory.py::_SQLiteADKMemorySQLMixin"
    title: "SQLite ADK memory store mixin"
tags:
  - sqlspec
  - adk
  - sqlite
  - deduplication
---

# ch05:t24 — Deduplicate SQLite ADK Session and Memory CRUD

## Objective & Scope Boundary

Configure `ADKSQLDialect(placeholder="qmark")` on `_SQLiteADKSessionSQLMixin` and `_SQLiteADKMemorySQLMixin`[^sqlite-adk-session][^sqlite-adk-memory]. Remove duplicated drop-table, get/list/delete session, `delete_before`, state lookup, default read-modify-upsert delta-merge, and memory delete SQL builders. Keep SQLite Julian timestamp encoding (`datetime_to_julian` / `julian_to_datetime`) and FTS5 virtual table search and companion sync intact.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/_adk/session.py:49-180` — Shared `ADKSQLDialect` CRUD builders from `ch05:t22`.
- `src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/session.py:145-320` and `528-617` — Session SQL builders and sync/async delta-merge methods.
- `src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/memory.py:130-260` — Memory drop and delete SQL builders.

## Contracts & Edge Cases

- Set `_adk_dialect = ADKSQLDialect(placeholder="qmark")` on both mixins and override `_encode_session_timestamp` / `_encode_memory_timestamp` to `datetime_to_julian`.
- Delete duplicated `_drop_*`, `_get_session_sql_and_params`, `_list_sessions_sql_and_params`, `_delete_session_sqls_and_params`, `_delete_before_sql_and_params`, `_get_app_state_sql_and_params`, `_get_user_state_sql_and_params`, `_get_metadata_sql_and_params`, `_merge_app_state_delta_*`, `_merge_user_state_delta_*`, `_delete_by_session_sql_and_params`, and `_delete_older_than_sql_and_params`.
- Keep SQLite-specific DDL, FTS5 virtual tables, `reconcile_companion_objects_*`, explicit write transactions, and cosine-similarity embedding fallback intact.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| SQLite ADK session & memory suites | `src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py` | All SQLite sync/async ADK session, Julian date, state-delta, and FTS5/embedding memory tests pass unchanged. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/session.py src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/memory.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/session.py src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/memory.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py -q --tb=short
```

## Acceptance Criteria

- [ ] Both SQLite ADK mixins inherit shared CRUD SQL builders and default state-delta merges via `ADKSQLDialect(placeholder="qmark")`.
- [ ] `ruff`, `mypy`, and `test_sqlite.py` pass cleanly.
