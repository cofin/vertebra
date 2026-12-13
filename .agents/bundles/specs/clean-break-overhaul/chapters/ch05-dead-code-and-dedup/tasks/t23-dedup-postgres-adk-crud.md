---
type: Task
id: "ch05:t23"
chapter_id: ch05-dead-code-and-dedup
title: "Deduplicate PostgreSQL ADK session and memory CRUD"
description: "Configure _adk_dialect on _PostgresADKSessionSQLMixin and _PostgresADKMemorySQLMixin and remove duplicated table-drop, session CRUD, and memory delete/scope SQL builders."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch05:t22"
read_set:
  - "src/py/vertebra/extensions/sqlspec/_adk/session.py:49-180"
  - "src/py/vertebra/extensions/sqlspec/adapters/postgres/adk/session.py:47-240"
  - "src/py/vertebra/extensions/sqlspec/adapters/postgres/adk/memory.py:41-155"
  - "src/py/vertebra/extensions/sqlspec/adapters/postgres/adk/memory.py:210-320"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/adk/session.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/adk/memory.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py
estimated_loc: 120
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 822c3753
sources:
  - id: pg-adk-session
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/postgres/adk/session.py::_PostgresADKSessionSQLMixin"
    title: "PostgreSQL ADK session store mixin"
  - id: pg-adk-memory
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/postgres/adk/memory.py::_PostgresADKMemorySQLMixin"
    title: "PostgreSQL ADK memory store mixin"
tags:
  - sqlspec
  - adk
  - postgres
  - deduplication
---

# ch05:t23 — Deduplicate PostgreSQL ADK Session and Memory CRUD

## Objective & Scope Boundary

Configure `ADKSQLDialect(placeholder="dollar", drop_semicolon=True)` and `_quote_table = pg_table_ref` on `_PostgresADKSessionSQLMixin` and `_PostgresADKMemorySQLMixin`, deleting duplicated drop-table, get/list/delete session, `delete_before`, state lookup, memory drop, memory scope `WHERE`, and memory delete SQL builders while keeping PostgreSQL JSONB/vector/BM25/atomic-merge SQL intact[^pg-adk-session][^pg-adk-memory].

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/_adk/session.py:49-180` — Shared `ADKSQLDialect` CRUD builders from `ch05:t22`.
- `src/py/vertebra/extensions/sqlspec/adapters/postgres/adk/session.py:47-240` — Drop, get, list, delete, and state SQL builders.
- `src/py/vertebra/extensions/sqlspec/adapters/postgres/adk/memory.py:41-155` and `210-320` — Memory drop, scope `WHERE`, and delete SQL builders.

## Contracts & Edge Cases

- Set `_adk_dialect = ADKSQLDialect(placeholder="dollar", drop_semicolon=True)` and override `_quote_table(self, name: str) -> str` to return `pg_table_ref(name)` on both mixins.
- Delete local duplicates of `_drop_app_states_table_sql`, `_drop_user_states_table_sql`, `_drop_metadata_table_sql`, `_drop_tables_sql`, `_get_session_sql_and_params`, `_list_sessions_sql_and_params`, `_delete_session_sqls_and_params`, `_delete_before_sql_and_params`, `_get_app_state_sql_and_params`, `_get_user_state_sql_and_params`, `_get_metadata_sql_and_params`, `_drop_memory_table_sql`, `_delete_by_session_sql_and_params`, `_delete_older_than_sql_and_params`, and `_build_memory_scope_where`.
- Preserve PostgreSQL-specific `::jsonb`, `::vector`, BM25/RRF hybrid search, `RETURNING`, `ON CONFLICT ... jsonb || ...` atomic state-delta merges, and `pg_ensure_utc` timestamp encoding.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| PostgreSQL ADK session & memory suites | `src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py` | All PostgreSQL sync/async ADK session, event, scoped-state, and vector/BM25/FTS memory tests pass unchanged. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/postgres/adk/session.py src/py/vertebra/extensions/sqlspec/adapters/postgres/adk/memory.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/postgres/adk/session.py src/py/vertebra/extensions/sqlspec/adapters/postgres/adk/memory.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py -q --tb=short
```

## Acceptance Criteria

- [x] Both PostgreSQL ADK mixins inherit shared CRUD SQL builders via `ADKSQLDialect(placeholder="dollar", drop_semicolon=True)`.
- [x] `ruff`, `mypy`, and `test_postgres.py` pass cleanly.

## Notes & Discoveries

The PostgreSQL engine locks state before merging it. Preserve its transaction and do not substitute a JSONB concatenation expression.
