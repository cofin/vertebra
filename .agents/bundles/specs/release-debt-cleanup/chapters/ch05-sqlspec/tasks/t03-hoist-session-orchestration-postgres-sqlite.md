---
type: Task
id: "ch05-sqlspec:t03"
chapter_id: ch05-sqlspec
title: "Hoist ADK session orchestration: base, Postgres, SQLite"
description: "Add template session methods to the _adk.py session store bases and delete the hand-written Postgres and SQLite copies."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch05-sqlspec:t02"
read_set:
  - "src/py/vertebra/extensions/sqlspec/_adk.py::AdapterSyncADKStore"
  - "src/py/vertebra/extensions/sqlspec/adapters/postgres/adk.py::PostgresSyncADKStore"
  - "src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk.py::SQLiteSyncADKStore"
files:
  - src/py/vertebra/extensions/sqlspec/_adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
tests:
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
estimated_loc: 450
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T23:05:00Z"
last_verified_commit: 234bd468
last_reviewed_commit: 234bd468
verification_evidence: "Dual review remediated at 234bd468: ruff/mypy/pyright 0 errors across 136 files; 1,965 passed in 43.95s; provider/_sync.py and provider/_async.py aligned; review_setup validate exit 0"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T23:05:00Z"
commit: 9a2c894e
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: adk-base
    resource: src/py/vertebra/extensions/sqlspec/_adk/__init__.py
    title: "Shared ADK store bases and helpers"
  - id: postgres-adk
    resource: src/py/vertebra/extensions/sqlspec/adapters/postgres/adk/__init__.py
    title: "Postgres ADK stores"
tags:
  - sqlspec
  - cleanup
  - adk
  - duplication
---

# Hoist ADK session orchestration: base, Postgres, SQLite

## Objective & Scope Boundary

Start scout finding 2 [^scout]. The five session operations live once in `_adk.py`; Postgres and SQLite supply only SQL and hooks. Class: `equivalent`. Requirement: R3.

## Bounded Read Manifest

- `_adk.py::AdapterSyncADKStore` and `::AdapterAsyncADKStore`.
- `adapters/postgres/adk.py::PostgresSyncADKStore`, `::PostgresAsyncADKStore`, `::_PostgresADKSessionSQLMixin`.
- `adapters/sqlite/adk.py::SQLiteSyncADKStore`, `::SQLiteAsyncADKStore`, `::_SQLiteADKSessionSQLMixin`.

## Contracts & Edge Cases

- Template methods on `AdapterSyncADKStore` and `AdapterAsyncADKStore`: `create_session`, `get_session`, `append_event_and_update_state`, `get_app_state`, `get_user_state`.
- Engine differences become hooks with no flags: a begin-write hook, a statement hook that returns either a `RETURNING` statement or an insert plus re-select pair, and a timestamp encode hook.
- Each engine keeps its own transaction boundaries. The hoist must not move a `begin()` or `commit()` across a statement.
- Exception types and messages stay byte-identical for every engine. Where engines raise different text today, the shared operation takes the message from an engine hook or class attribute, so public ADK store methods raise exactly what they raise now.
- If an engine needs a flag or a condition-heavy branch to fit, keep its explicit method and record the keep reason in the chapter `planner-notes.md` (R3).

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Create and read | Postgres and SQLite `create_session` then `get_session` | Same `StoredSession` fields |
| Append event | `append_event_and_update_state` with scoped state | Event row written and state merged in one transaction |
| Missing table | Read before DDL | Same default return as before |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py \
  src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py \
  src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py \
  -q --tb=short
```

## Acceptance Criteria

- Postgres and SQLite stores define none of the five session methods.
- Tests asserting message text pass unchanged.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec], [^adk-base], [^postgres-adk].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^adk-base]: `src/py/vertebra/extensions/sqlspec/_adk/__init__.py` — Shared ADK store bases and helpers.
[^postgres-adk]: `src/py/vertebra/extensions/sqlspec/adapters/postgres/adk/__init__.py` — Postgres ADK stores.
