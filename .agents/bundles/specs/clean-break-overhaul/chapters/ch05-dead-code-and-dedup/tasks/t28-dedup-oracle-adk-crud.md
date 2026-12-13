---
type: Task
id: "ch05:t28"
chapter_id: ch05-dead-code-and-dedup
title: "Deduplicate Oracle ADK session and memory CRUD"
description: "Configure _adk_dialect on _OracleADKSessionSQLMixin and _OracleADKMemorySQLMixin and remove duplicated table-drop, session CRUD, and memory delete/scope SQL builders."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch05:t22"
read_set:
  - "src/py/vertebra/extensions/sqlspec/_adk/session.py:49-180"
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/adk/session.py:110-310"
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/adk/session.py:600-700"
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/adk/memory.py:100-290"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/adk/session.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/adk/memory.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py
estimated_loc: 130
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 822c3753
sources:
  - id: oracle-adk-session
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/oracle/adk/session.py::_OracleADKSessionSQLMixin"
    title: "Oracle ADK session store mixin"
  - id: oracle-adk-memory
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/oracle/adk/memory.py::_OracleADKMemorySQLMixin"
    title: "Oracle ADK memory store mixin"
tags:
  - sqlspec
  - adk
  - oracle
  - deduplication
---

# ch05:t28 — Deduplicate Oracle ADK Session and Memory CRUD

## Objective & Scope Boundary

Configure `ADKSQLDialect(placeholder="colon", named_params=True, limit_style="offset_fetch")`, `_quote_table = oracle_table_ref`, and `_render_drop_table_sql` (`plsql_ignore_missing`) on `_OracleADKSessionSQLMixin` and `_OracleADKMemorySQLMixin`[^oracle-adk-session][^oracle-adk-memory]. Delete duplicated session table-drop, get/list/delete session, `delete_before`, state lookup, memory scope `WHERE`, and memory delete SQL builders. Keep Oracle `plsql_ignore_missing` drop semantics (including memory index drops), `SYSTIMESTAMP`, `FOR UPDATE` delta locking, `VECTOR_DISTANCE`, and `oracle_ensure_utc` intact.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/_adk/session.py:49-180` — Shared `ADKSQLDialect` CRUD builders and `_render_drop_table_sql` hook from `ch05:t22`.
- `src/py/vertebra/extensions/sqlspec/adapters/oracle/adk/session.py:110-310` and `600-700` — `plsql_ignore_missing` drop builders, session SQL builders, and `FOR UPDATE` delta-merge overrides.
- `src/py/vertebra/extensions/sqlspec/adapters/oracle/adk/memory.py:100-290` — Memory index/table drop (`plsql_ignore_missing`), scope `WHERE`, and delete SQL builders.

## Contracts & Edge Cases

- Set `_adk_dialect = ADKSQLDialect(placeholder="colon", named_params=True, limit_style="offset_fetch")`, override `_quote_table(self, name: str) -> str` to return `oracle_table_ref(name)`, and override `_render_drop_table_sql(self, table_name: str) -> str` to return `plsql_ignore_missing(f"DROP TABLE {oracle_table_ref(table_name)}")` on both mixins.
- On `_OracleADKSessionSQLMixin`, delete local duplicates of `_drop_app_states_table_sql`, `_drop_user_states_table_sql`, `_drop_metadata_table_sql`, `_drop_tables_sql` (now generated via `_render_drop_table_sql` using `plsql_ignore_missing(...)`), `_get_session_sql_and_params`, `_list_sessions_sql_and_params`, `_delete_session_sqls_and_params`, `_delete_before_sql_and_params`, `_get_app_state_sql_and_params`, `_get_user_state_sql_and_params`, and `_get_metadata_sql_and_params`.
- On `_OracleADKMemorySQLMixin`, delete local duplicates of `_build_memory_scope_where`, `_delete_by_session_sql_and_params`, and `_delete_older_than_sql_and_params`; keep `_drop_memory_table_sql` for dropping the Oracle indexes via `plsql_ignore_missing(..., code=-1418)` before appending `self._render_drop_table_sql(self._memory_table)`.
- Keep Oracle `plsql_ignore_missing(...)` drop wrapping, `FOR UPDATE` state-delta locking, `SYSTIMESTAMP`, and `VECTOR` index DDL intact.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Oracle ADK session & memory suites | `src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py` | All Oracle sync/async ADK session, named `:param` binding, `FETCH NEXT`, `FOR UPDATE` state merge, and memory tests pass unchanged. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/oracle/adk/session.py src/py/vertebra/extensions/sqlspec/adapters/oracle/adk/memory.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/oracle/adk/session.py src/py/vertebra/extensions/sqlspec/adapters/oracle/adk/memory.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py -q --tb=short
```

## Acceptance Criteria

- [ ] Both Oracle ADK mixins inherit shared CRUD SQL builders via `ADKSQLDialect(placeholder="colon", named_params=True, limit_style="offset_fetch")`.
- [ ] `ruff`, `mypy`, and `test_oracle.py` pass cleanly.
