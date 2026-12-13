---
type: Task
id: "ch05:t30"
chapter_id: ch05-dead-code-and-dedup
title: "Deduplicate Spanner ADK session and memory CRUD"
description: "Configure _adk_dialect on _SpannerADKSessionMixin and _SpannerADKMemoryMixin and remove duplicated table-drop, session CRUD, default state-delta merge, and memory delete/scope SQL builders."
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
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py:220-365"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py:490-580"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py:869-1145"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/memory.py:340-520"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/memory.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_adk_events.py
estimated_loc: 150
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 822c3753
sources:
  - id: spanner-adk-session
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py::_SpannerADKSessionMixin"
    title: "Spanner ADK session store mixin"
  - id: spanner-adk-memory
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/memory.py::_SpannerADKMemoryMixin"
    title: "Spanner ADK memory store mixin"
tags:
  - sqlspec
  - adk
  - spanner
  - deduplication
---

# ch05:t30 — Deduplicate Spanner ADK Session and Memory CRUD

## Objective & Scope Boundary

Configure `ADKSQLDialect(placeholder="at", named_params=True, delete_events_explicitly=True)` and `_quote_table = validate_spanner_identifier` on `_SpannerADKSessionMixin` and `_SpannerADKMemoryMixin`[^spanner-adk-session][^spanner-adk-memory]. Override `_metadata_key_column` on `_SpannerADKSessionMixin` (for GoogleSQL `` "`key`" `` vs Spangres `'"key"'`) and `_encode_memory_timestamp` on `_SpannerADKMemoryMixin` (for `.isoformat()` cutoffs). Delete duplicated drop-table, get/list/delete session, `delete_before`, state lookup, memory scope `WHERE`, and memory delete SQL builders while keeping Spanner GoogleSQL/Spangres `json_expr`, property-graph/vector/RRF search, and transactional `append_event_and_update_state` intact.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/_adk/session.py:49-180` and `src/py/vertebra/extensions/sqlspec/_adk/memory.py:35-120` — Shared `ADKSQLDialect` CRUD builders, `_metadata_key_column`, and `_encode_memory_timestamp` hooks from `ch05:t22`.
- `src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py:220-365`, `490-580`, and `869-1145` — Session CRUD builders, `_get_metadata_sql_and_params`, `_metadata_key_col`, `_delete_before_sql_and_params`, and sync/async Spanner ADK stores.
- `src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/memory.py:340-520` — Memory drop, scope `WHERE`, and delete SQL builders (`src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/memory.py:480-509`).

## Contracts & Edge Cases

- Set `_adk_dialect = ADKSQLDialect(placeholder="at", named_params=True, delete_events_explicitly=True)` and override `_quote_table(self, name: str) -> str` via `validate_spanner_identifier` on both mixins.
- On `_SpannerADKSessionMixin`:
  - Keep `_metadata_key_col(dialect: Literal["googlesql", "spangres"]) -> str` (`'"key"'` for `"spangres"` and `` "`key`" `` for `"googlesql"`, `src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py:575-576`) and override `_metadata_key_column(self) -> str` to return `self._metadata_key_col(config_dialect(self._config))` so inherited `_get_metadata_sql_and_params` quotes the reserved `key` column dynamically for both GoogleSQL and Spangres.
  - Ensure `_encode_session_timestamp(self, dt: datetime) -> str` returns `parse_utc_timestamp(dt).isoformat()` (matching live `src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py:164`, `516`, `529`, `542`).
- On `_SpannerADKMemoryMixin`:
  - Override `_encode_memory_timestamp(self, dt: datetime) -> str` to return `parse_utc_timestamp(dt).isoformat()` so inherited `_delete_older_than_sql_and_params` binds `@cutoff` as an ISO-8601 string (`src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/memory.py:499`).
- Delete duplicated `_drop_*`, `_get_session_sql_and_params`, `_list_sessions_sql_and_params`, `_delete_session_sqls_and_params`, `_delete_before_sql_and_params`, `_get_app_state_sql_and_params`, `_get_user_state_sql_and_params`, `_get_metadata_sql_and_params`, `_drop_memory_table_sql`, `_scope_sql_and_params`, `_delete_by_session_sql_and_params`, and `_delete_older_than_sql_and_params`.
- Keep Spanner-specific `json_expr(col, dialect)`, `_metadata_key_col`, interleaved table DDL, Spanner property-graph/vector/hybrid-RRF search methods (`build_*_sql`), and transactional `append_event_and_update_state` untouched.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Spanner ADK session, event & memory suites | `src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py`, `src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_adk_events.py` | All Spanner sync/async ADK session, GoogleSQL/Spangres JSON, property-graph, vector, and hybrid-RRF memory tests pass unchanged. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/memory.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/memory.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [ ] Both Spanner ADK mixins inherit shared CRUD SQL builders via `ADKSQLDialect(placeholder="at", named_params=True, delete_events_explicitly=True)` while preserving dynamic GoogleSQL/Spangres `_metadata_key_column` quoting and UTC ISO-8601 `_encode_session_timestamp` / `_encode_memory_timestamp` formatting.
- [ ] `ruff`, `mypy`, `test_spanner.py`, and `test_spanner_adk_events.py` pass cleanly.
