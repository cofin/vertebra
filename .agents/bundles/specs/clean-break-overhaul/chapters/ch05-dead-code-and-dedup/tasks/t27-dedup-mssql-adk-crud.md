---
type: Task
id: "ch05:t27"
chapter_id: ch05-dead-code-and-dedup
title: "Deduplicate MSSQL ADK session and memory CRUD"
description: "Configure _adk_dialect on _MSSQLADKSessionSQLMixin and _MSSQLADKMemorySQLMixin and remove duplicated table-drop, session CRUD, and memory delete SQL builders."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch05:t22"
read_set:
  - "src/py/vertebra/extensions/sqlspec/_adk/session.py:49-180"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/_common.py:150-156"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/session.py:160-360"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/session.py:620-784"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py:120-260"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/session.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py
estimated_loc: 130
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 822c3753
sources:
  - id: mssql-adk-session
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/session.py::_MSSQLADKSessionSQLMixin"
    title: "MSSQL ADK session store mixin"
  - id: mssql-adk-memory
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py::_MSSQLADKMemorySQLMixin"
    title: "MSSQL ADK memory store mixin"
tags:
  - sqlspec
  - adk
  - mssql
  - deduplication
---

# ch05:t27 — Deduplicate MSSQL ADK Session and Memory CRUD

## Objective & Scope Boundary

Configure `ADKSQLDialect(placeholder="qmark", limit_style="tsql_offset_fetch", metadata_key_column="[key]")` and `_render_drop_table_sql` (`drop_if_exists_sql`) on `_MSSQLADKSessionSQLMixin` and `_MSSQLADKMemorySQLMixin` to match T-SQL `OFFSET ? ROWS FETCH NEXT ? ROWS ONLY` pagination, `[key]` metadata column quoting, bracket-quoted table references, and `IF OBJECT_ID(...) IS NOT NULL DROP TABLE` drops[^mssql-adk-session][^mssql-adk-memory]. Delete duplicated drop-table, get/list/delete session, `delete_before`, state lookup, and memory delete SQL builders. Keep T-SQL `IF NOT EXISTS` DDL, `MERGE` upserts, and SQL Server 2025 native `VECTOR` search intact.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/_adk/session.py:49-180` — Shared `ADKSQLDialect` CRUD builders and `_render_drop_table_sql` hook from `ch05:t22`.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/_common.py:150-156` — `drop_if_exists_sql` T-SQL `IF OBJECT_ID(...)` drop builder.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/session.py:160-360` and `620-784` — Session CRUD builders (`[key]` metadata column, `OFFSET ? ROWS FETCH NEXT ? ROWS ONLY`) and sync/async store overrides.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py:120-260` — Memory drop and delete SQL builders.

## Contracts & Edge Cases

- Set `_adk_dialect = ADKSQLDialect(placeholder="qmark", limit_style="tsql_offset_fetch", metadata_key_column="[key]")`, override `_quote_table(self, name: str) -> str` to return `mssql_table_ref(name)`, and override `_render_drop_table_sql(self, table_name: str) -> str` to return `drop_if_exists_sql(table_name)` on both mixins.
- Delete local duplicates of `_drop_*` (now built via `_render_drop_table_sql` emitting `IF OBJECT_ID(...) IS NOT NULL DROP TABLE ...;`), `_get_session_sql_and_params`, `_list_sessions_sql_and_params`, `_delete_session_sqls_and_params`, `_delete_before_sql_and_params`, `_get_app_state_sql_and_params`, `_get_user_state_sql_and_params`, `_get_metadata_sql_and_params`, `_drop_memory_table_sql`, `_delete_by_session_sql_and_params`, and `_delete_older_than_sql_and_params`.
- Keep MSSQL `MERGE` state upserts, `IF NOT EXISTS` idempotent DDL, companion index sync, and `VECTOR` search untouched.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| MSSQL ADK session & memory suites | `src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py` | All MSSQL sync/async ADK session, event, `OFFSET/FETCH NEXT` pagination, and memory tests pass unchanged. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/session.py src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/session.py src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py -q --tb=short
```

## Acceptance Criteria

- [ ] Both MSSQL ADK mixins inherit shared CRUD SQL builders via `ADKSQLDialect`.
- [ ] `ruff`, `mypy`, and `test_mssql.py` pass cleanly.
