---
type: Task
id: "ch05:t26"
chapter_id: ch05-dead-code-and-dedup
title: "Deduplicate MySQL ADK session and memory CRUD"
description: "Configure _adk_dialect on _MySQLADKSessionSQLMixin and _MySQLADKMemorySQLMixin and remove duplicated table-drop, session CRUD, and memory delete/scope SQL builders."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch05:t22"
read_set:
  - "src/py/vertebra/extensions/sqlspec/_adk/session.py:49-180"
  - "src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/session.py:180-340"
  - "src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/session.py:550-615"
  - "src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/memory.py:140-260"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/session.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/memory.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py
estimated_loc: 120
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 822c3753
sources:
  - id: mysql-adk-session
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/session.py::_MySQLADKSessionSQLMixin"
    title: "MySQL ADK session store mixin"
  - id: mysql-adk-memory
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/memory.py::_MySQLADKMemorySQLMixin"
    title: "MySQL ADK memory store mixin"
tags:
  - sqlspec
  - adk
  - mysql
  - deduplication
---

# ch05:t26 — Deduplicate MySQL ADK Session and Memory CRUD

## Objective & Scope Boundary

Configure `ADKSQLDialect(placeholder="qmark", metadata_key_column="`key`")` on `_MySQLADKSessionSQLMixin` and `_MySQLADKMemorySQLMixin`, deleting duplicated drop-table, get/list/delete session, `delete_before`, state lookup, and memory delete SQL builders while preserving MySQL `InnoDB`/`utf8mb4` DDL, `UTC_TIMESTAMP(6)`, `ON DUPLICATE KEY UPDATE`, `JSON_MERGE_PATCH`, and MySQL 9 native vector probing[^mysql-adk-session][^mysql-adk-memory].

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/_adk/session.py:49-180` — Shared `ADKSQLDialect` CRUD builders from `ch05:t22`.
- `src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/session.py:180-340` and `550-615` — Session drop, get, list, delete, and metadata SQL builders.
- `src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/memory.py:140-260` — Memory drop and delete SQL builders.

## Contracts & Edge Cases

- Set `_adk_dialect = ADKSQLDialect(placeholder="qmark", metadata_key_column="`key`")` on both mixins so MySQL's reserved `key` column stays backtick-quoted.
- Delete local duplicates of `_drop_*`, `_get_session_sql_and_params`, `_list_sessions_sql_and_params`, `_delete_session_sqls_and_params`, `_delete_before_sql_and_params`, `_get_app_state_sql_and_params`, `_get_user_state_sql_and_params`, `_get_metadata_sql_and_params`, `_drop_memory_table_sql`, `_delete_by_session_sql_and_params`, and `_delete_older_than_sql_and_params`.
- Preserve `naive_utc` timestamp encoding, `JSON_MERGE_PATCH` state-delta merges, and MySQL 9 native `VECTOR` capability probing.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| MySQL ADK session & memory suites | `src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py` | All MySQL sync/async ADK session, event, scoped-state, and vector/text memory tests pass unchanged. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/session.py src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/memory.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/session.py src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/memory.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py -q --tb=short
```

## Acceptance Criteria

- [ ] Both MySQL ADK mixins inherit shared CRUD SQL builders via `ADKSQLDialect(placeholder="qmark", metadata_key_column="`key`")`.
- [ ] `ruff`, `mypy`, and `test_mysql.py` pass cleanly.
