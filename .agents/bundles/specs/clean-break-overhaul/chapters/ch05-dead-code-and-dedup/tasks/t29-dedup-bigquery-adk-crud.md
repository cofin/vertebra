---
type: Task
id: "ch05:t29"
chapter_id: ch05-dead-code-and-dedup
title: "Deduplicate BigQuery ADK session and memory CRUD"
description: "Configure _adk_dialect on _BigQueryADKSessionMixin and _BigQueryADKMemoryMixin and remove duplicated table-drop, session CRUD, default state-delta merge, and memory delete SQL builders."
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
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/session.py:215-365"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/session.py:460-530"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/session.py:650-765"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/memory.py:120-305"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/session.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/memory.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery_adk_events.py
estimated_loc: 140
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 822c3753
sources:
  - id: bq-adk-session
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/session.py::_BigQueryADKSessionMixin"
    title: "BigQuery ADK session store mixin"
  - id: bq-adk-memory
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/memory.py::_BigQueryADKMemoryMixin"
    title: "BigQuery ADK memory store mixin"
tags:
  - sqlspec
  - adk
  - bigquery
  - deduplication
---

# ch05:t29 — Deduplicate BigQuery ADK Session and Memory CRUD

## Objective & Scope Boundary

Configure `ADKSQLDialect(placeholder="at", named_params=True, metadata_key_column="`key`", delete_events_explicitly=True)` on both BigQuery ADK mixins, overriding `_session_extra_where` on `_BigQueryADKSessionMixin` and `_memory_extra_where`/`_encode_memory_timestamp` on `_BigQueryADKMemoryMixin`[^bq-adk-session][^bq-adk-memory]. Delete duplicated drop-table, get/list/delete session, `delete_before`, state lookup, delta-merge (`_merge_*_state_delta_*`), and memory delete SQL builders. Preserve BigQuery `partition_filter_clause("create_time" | "timestamp", require_filter=...)` on session and memory tables, `lookup_window_days` (`@window_start`), UTC ISO-8601 cutoffs, partitioned/clustered DDL, GoogleSQL `MERGE`, and vector search.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/_adk/session.py:49-180` and `src/py/vertebra/extensions/sqlspec/_adk/memory.py:35-120` — Shared `ADKSQLDialect` CRUD builders, `_session_extra_where`, `_memory_extra_where`, `_encode_memory_timestamp`, and default delta-merge implementations from `ch05:t22`.
- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/session.py:215-365`, `460-530`, and `650-765` — Partition-filtered session SQL builders, `_delete_before_sql_and_params`, backtick `` `key` `` metadata lookup, and duplicated `_merge_*_state_delta_*` methods.
- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/memory.py:120-305` — Memory drop and partition-filtered delete SQL builders (`src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/memory.py:268-298`).

## Contracts & Edge Cases

- Set `_adk_dialect = ADKSQLDialect(placeholder="at", named_params=True, metadata_key_column="`key`", delete_events_explicitly=True)` and override `_quote_table` to BigQuery's `qualify_store_table(self._config, name)` helper on both mixins.
- Override `_session_extra_where(self, *, table_kind: Literal["sessions", "events", "user_states"], include_lookup_window: bool = False) -> tuple[str, list[tuple[str, Any]]]` on `_BigQueryADKSessionMixin`:
  - Read `_, _, require_filter, lookup_window_days = partition_settings(self._config)`.
  - For `table_kind == "user_states"`, return `("", [])`.
  - For `table_kind == "events"`, return `(partition_filter_clause("timestamp", require_filter=require_filter), [])`.
  - For `table_kind == "sessions"`, start with `extra = partition_filter_clause("create_time", require_filter=require_filter)` and `pairs = []`; when `include_lookup_window and lookup_window_days is not None`, append `" AND create_time >= @window_start"` and `("window_start", (datetime.now(UTC) - timedelta(days=lookup_window_days)).isoformat())`.
- Ensure `_BigQueryADKSessionMixin._encode_session_timestamp(self, dt: datetime) -> str` returns `parse_utc_timestamp(dt).isoformat()` (matching live `src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/session.py:145`, `490`, `503`, `514`).
- Override `_memory_extra_where(self) -> tuple[str, list[tuple[str, Any]]]` and `_encode_memory_timestamp(self, dt: datetime) -> str` on `_BigQueryADKMemoryMixin`:
  - `_memory_extra_where` reads `_, _, require_filter, _ = partition_settings(self._config)` and returns `(partition_filter_clause("timestamp", require_filter=require_filter), [])`, preserving partition filters required by BigQuery tables with `require_partition_filter=True` across inherited `_delete_by_session_sql_and_params` and `_delete_older_than_sql_and_params` (`src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/memory.py:268-298`).
  - `_encode_memory_timestamp` returns `parse_utc_timestamp(dt).isoformat()` so `@cutoff` remains an ISO-8601 string (`src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/memory.py:287`).
- Delete duplicated `_drop_*`, `_get_session_sql_and_params`, `_list_sessions_sql_and_params`, `_delete_session_sqls_and_params`, `_delete_before_sql_and_params`, `_get_app_state_sql_and_params`, `_get_user_state_sql_and_params`, `_get_metadata_sql_and_params`, `_merge_app_state_delta_sync`/`async`, `_merge_user_state_delta_sync`/`async`, `_drop_memory_table_sql`, `_delete_by_session_sql_and_params`, and `_delete_older_than_sql_and_params` (all session, event, and memory queries inherit BigQuery partition filters and `lookup_window_days` via `_session_extra_where` and `_memory_extra_where`).
- Keep BigQuery partitioned/clustered DDL, GoogleSQL `MERGE` state upserts, and BigQuery `VECTOR_SEARCH` queries intact.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| BigQuery ADK session, partition filters, event & memory suites | `src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py`, `src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery_adk_events.py` | All BigQuery sync/async ADK session, `@param` binding, `require_partition_filter=True` partition clauses, `lookup_window_days` (`@window_start`), explicit event deletion, state-delta merge, and memory tests pass unchanged. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/session.py src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/memory.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/session.py src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/memory.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [ ] Both BigQuery ADK mixins inherit shared CRUD SQL builders and default state-delta merges via `ADKSQLDialect(placeholder="at", named_params=True, metadata_key_column="`key`", delete_events_explicitly=True)` while preserving `partition_filter_clause`, `lookup_window_days`, and UTC ISO-8601 timestamp cutoffs via `_session_extra_where`, `_memory_extra_where`, `_encode_session_timestamp`, and `_encode_memory_timestamp`.
- [ ] `ruff`, `mypy`, `test_bigquery.py`, and `test_bigquery_adk_events.py` pass cleanly.
