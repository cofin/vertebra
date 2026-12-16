---
type: Task
id: "ch05:t16"
chapter_id: ch05-duckdb-sqlite-bigquery-spanner-databricks
title: "Raise on GoogleSQL-only OPTIONS clauses in Spangres (#471)"
description: "Reject table_options, index_options, session_table_options, events_table_options, memory_table_options, and expires_index_options with ImproperConfigurationError when targeting spangres."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py:51-60"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py:340-420"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py:418-490"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py:649-670"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/memory.py:530-595"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/memory.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_adk_events.py
estimated_loc: 115
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: sqlspec-spanner-events
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py::SpannerEventQueueStore
    title: "SQLSpec Spanner event queue store DDL options"
  - id: sqlspec-spanner-adk-sess
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py::_SpannerADKSessionMixin._build_session_ddl
    title: "SQLSpec Spanner ADK session/events DDL builder"
  - id: sqlspec-spanner-adk-mem
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/memory.py
    title: "SQLSpec Spanner ADK memory store DDL builder"
tags:
  - spanner
  - spangres
  - sqlspec
  - validation
completed_at: 2026-12-16T01:53:01Z
blocked_reason: null
---

# Task ch05:t16 — Raise on GoogleSQL-only OPTIONS clauses in Spangres (#471)

## Objective & Scope Boundary

Raise a descriptive `ImproperConfigurationError` (or `NotSupportedError`) instead of silently ignoring GoogleSQL-only `OPTIONS (...)` configuration (`table_options`, `index_options`, `session_table_options`, `events_table_options`, `memory_table_options`, `expires_index_options`) when targeting a `spangres` (PostgreSQL dialect) Spanner database across `events.py`, `adk/session.py`, and `adk/memory.py`[^sqlspec-spanner-events][^sqlspec-spanner-adk-sess][^sqlspec-spanner-adk-mem]. Covers GitHub issue `#471`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py:51-60` and `340-420` (`SpannerEventQueueStore.__init__`, `_table_ddl`, `_index_ddl`, `_normalize_ddl_options`)
- `src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py:418-490` (`_build_session_ddl`, `_render_events_ddl`) and `649-670` (`_extract_session_store_options`)
- `src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/memory.py:530-595` (`_build_memory_ddl`)

## Contracts & Edge Cases

- In `SpannerEventQueueStore.__init__` / `_table_ddl` / `_index_ddl` (`events.py`), raise `ImproperConfigurationError` naming `table_options` or `index_options` and `spangres` when a non-empty value is supplied under `dialect == "spangres"` (whitespace-only strings continue normalizing to `None`).
- In `adk/session.py`, update `_extract_session_store_options` (`src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py:650-659`) to inspect `adk.get("expires_index_options")` alongside `session_table_options` and `events_table_options`, raising `ImproperConfigurationError` when any non-empty value is supplied under `dialect == "spangres"` (and likewise guard `_build_session_ddl` / `_render_events_ddl` if non-empty `OPTIONS` reach them under `spangres`).
- In `adk/memory.py` (`_build_memory_ddl`), raise `ImproperConfigurationError` when non-empty `memory_table_options` (`table_options`) is supplied under `dialect == "spangres"`.
- Preserve existing GoogleSQL `OPTIONS (...)` rendering verbatim when `dialect == "googlesql"`.

## Test Matrix

- Update and extend `src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_adk_events.py`:
  - Update `test_spanner_event_queue_table_and_index_options` so `SpangresSyncConfig` / `SpangresAsyncConfig` with `table_options` or `index_options` raises `ImproperConfigurationError`.
  - Add `@pytest.mark.parametrize` coverage verifying `session_table_options`, `events_table_options`, `expires_index_options`, and `memory_table_options` raise under `spangres` while whitespace-only values are harmless and `googlesql` renders `OPTIONS (...)`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/ src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_adk_events.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/ && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_adk_events.py -q --tb=short
```

## Acceptance Criteria

- Issue `#471` criteria pass: configuring GoogleSQL-only `OPTIONS` clauses under `spangres` raises `ImproperConfigurationError`.
- `ruff`, `mypy`, and `test_spanner_adk_events.py` pass with zero errors.
