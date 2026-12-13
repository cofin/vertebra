---
type: Task
id: "ch05:t25"
chapter_id: ch05-dead-code-and-dedup
title: "Deduplicate DuckDB ADK session and memory CRUD"
description: "Configure _adk_dialect on _DuckDBADKSessionSQLMixin and _DuckDBADKMemorySQLMixin and remove duplicated table-drop, session CRUD, default state-delta merge, and memory delete SQL builders."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch05:t22"
read_set:
  - "src/py/vertebra/extensions/sqlspec/_adk/session.py:49-180"
  - "src/py/vertebra/extensions/sqlspec/_adk/memory.py:35-120"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/session.py:160-340"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/session.py:385-418"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/session.py:613-780"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/memory.py:120-305"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/session.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/memory.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py
estimated_loc: 140
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 822c3753
sources:
  - id: duckdb-adk-session
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/session.py::_DuckDBADKSessionSQLMixin"
    title: "DuckDB ADK session store mixin"
  - id: duckdb-adk-memory
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/memory.py::_DuckDBADKMemorySQLMixin"
    title: "DuckDB ADK memory store mixin"
tags:
  - sqlspec
  - adk
  - duckdb
  - deduplication
---

# ch05:t25 — Deduplicate DuckDB ADK Session and Memory CRUD

## Objective & Scope Boundary

Configure `ADKSQLDialect(placeholder="qmark", delete_events_explicitly=True, delete_returning_clause=" RETURNING 1 AS deleted")` on `_DuckDBADKSessionSQLMixin` and `_DuckDBADKMemorySQLMixin`, deleting duplicated table-drop, session CRUD, state lookup, default delta-merge, and memory delete SQL builders[^duckdb-adk-session][^duckdb-adk-memory]. Preserve DuckDB's `RETURNING 1 AS deleted` clauses, UTC ISO-8601 timestamp cutoffs (`_encode_session_timestamp` and `_encode_memory_timestamp`), DuckDB-specific DDL, generated-column indexes, VSS/FTS extension search, and idle-session cascade cleanup.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/_adk/session.py:49-180` and `src/py/vertebra/extensions/sqlspec/_adk/memory.py:35-120` — Shared `ADKSQLDialect` CRUD builders, `delete_returning_clause`, and `_encode_memory_timestamp` hook from `ch05:t22`.
- `src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/session.py:160-340`, `385-418`, and `613-780` — Session CRUD SQL builders, `_delete_before_sql_and_params` (`RETURNING 1 AS deleted`), and sync/async delta-merge methods.
- `src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/memory.py:120-305` — Memory drop and delete SQL builders (`RETURNING 1 AS deleted` and `.isoformat()` cutoff).

## Contracts & Edge Cases

- Set `_adk_dialect = ADKSQLDialect(placeholder="qmark", delete_events_explicitly=True, delete_returning_clause=" RETURNING 1 AS deleted")` and override `_quote_table(self, name: str) -> str` via `format_duckdb_identifier` on both mixins so deleting a session deletes child events before the parent session row (DuckDB lacks cascading FK deletes) and `_delete_before_sql_and_params`, `_delete_by_session_sql_and_params`, and `_delete_older_than_sql_and_params` preserve `RETURNING 1 AS deleted` (`src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/session.py:400`, `src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/memory.py:280`, `299`).
- Override `_encode_memory_timestamp(self, dt: datetime) -> str` on `_DuckDBADKMemorySQLMixin` to return `ensure_utc(dt).isoformat()` (matching live `src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/memory.py:290`), and ensure `_DuckDBADKSessionSQLMixin._encode_session_timestamp(self, dt: datetime) -> str` normalizes to UTC via `ensure_utc(dt).isoformat()` (matching live `src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/session.py:396`, `497`).
- Remove duplicated `_drop_*`, `_get_session_sql_and_params`, `_list_sessions_sql_and_params`, `_delete_session_sqls_and_params`, `_delete_before_sql_and_params`, `_get_app_state_sql_and_params`, `_get_user_state_sql_and_params`, `_get_metadata_sql_and_params`, `_merge_app_state_delta_*`, `_merge_user_state_delta_*`, `_drop_memory_table_sql`, `_delete_by_session_sql_and_params`, and `_delete_older_than_sql_and_params`.
- Preserve DuckDB generated-column companion index checks, `delete_idle_sessions` child-event ordering, and DuckDB FTS/vector memory search.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| DuckDB ADK session & memory suites | `src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py` | All DuckDB sync/async ADK session, event, scoped-state, idle cleanup, and memory tests pass unchanged. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/session.py src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/memory.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/session.py src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/memory.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py -q --tb=short
```

## Acceptance Criteria

- [x] Both DuckDB ADK mixins inherit shared CRUD SQL builders and default state-delta merges via `ADKSQLDialect`.
- [x] `ruff`, `mypy`, and `test_duckdb.py` pass cleanly.
