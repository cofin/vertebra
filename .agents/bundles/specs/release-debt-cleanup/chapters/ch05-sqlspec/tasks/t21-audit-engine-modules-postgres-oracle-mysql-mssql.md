---
type: Task
id: "ch05-sqlspec:t21"
chapter_id: ch05-sqlspec
title: "Clean up MSSQL core, Postgres events, and Oracle events"
description: "Split build_connection_config in adapters/mssql/core.py, extract event decode helpers and direct channel reads in adapters/postgres/events.py, and narrow AQ exception handling and helpers in adapters/oracle/events.py."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch05-sqlspec:t13"
read_set:
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py
files:
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py
tests:
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/db/test_oracle_adapter.py
estimated_loc: 220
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
commit: 636daada
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: mssql-core
    resource: src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py
    title: "MSSQL SQLSpec core helpers"
  - id: postgres-events
    resource: src/py/vertebra/extensions/sqlspec/adapters/postgres/events.py
    title: "Postgres SQLSpec event backends"
  - id: oracle-events
    resource: src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py
    title: "Oracle SQLSpec AQ event backends"
tags:
  - sqlspec
  - cleanup
  - audit
  - over-check
---

# Clean up MSSQL core, Postgres events, and Oracle events

## Objective & Scope Boundary

Apply the targeted R1-R5 cuts verified across the Postgres, Oracle, MySQL, and MSSQL engine modules [^scout]. The remaining 13 modules in those four engines are clean and stay untouched. Class: `equivalent`. Requirements: R1-R5.

## Bounded Read Manifest

- `adapters/mssql/core.py:419-592`: 174-line `build_connection_config` [^mssql-core].
- `adapters/postgres/events.py:294-305,340,412-444,565-576,614,688-720`: channel probe and sync/async `dequeue` row and notify decoding [^postgres-events].
- `adapters/oracle/events.py:517,523,526,552,664,749,767-778,896,983,1001-1012`: `_encode_aq_frame`, `_decode_aq_event`, unused `queue_store`, channel probe, and row decoding [^oracle-events].

## Contracts & Edge Cases

- `adapters/mssql/core.py:419-592`: split `build_connection_config` into `_merge_odbc_connection_string`, `_normalize_mssql_aliases_and_timeouts`, and `_apply_mssql_driver_features`, bringing every function under 80 lines.
- `adapters/postgres/events.py:294-305,340,412-444,565-576,614,688-720`: read `event.channel` directly; extract `_row_to_event_message` and `_decode_pg_notify_event` so both sync and async `dequeue` drop under 80 lines.
- `adapters/oracle/events.py:517,523,526,552,664,749,767-778,896,983,1001-1012`: narrow `except Exception:` in `_encode_aq_frame` and `_decode_aq_event` to `except (SQLSpecError, TypeError, ValueError):`; delete the unused `queue_store` parameter; read `raw_ev.channel` directly; extract `_row_to_oracle_event_message`.
- Keep all public signatures, exception types, and driver-level keep-list probes intact.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| MSSQL config building | ODBC connection string, aliases, timeouts, driver features | Identical normalized config dict |
| Postgres events | Sync and async `dequeue` from table rows and `PG_NOTIFY` | Identical `EventMessage` payloads and channels |
| Oracle AQ events | `_encode_aq_frame`, `_decode_aq_event`, row decode | Identical frames, messages, and error propagation |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py \
  src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py \
  src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py \
  src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py \
  src/py/tests/unit/db/test_oracle_adapter.py \
  -q --tb=short
```

Run `make bench-micro` before the first edit and after the last; compare with `make bench-check`. This is outside the 60-second check.

## Acceptance Criteria

- `build_connection_config` and its three helpers in `adapters/mssql/core.py` are each under 80 lines.
- Sync and async `dequeue` in `adapters/postgres/events.py` are each under 80 lines and read `event.channel` directly.
- `adapters/oracle/events.py` has narrowed AQ `except` clauses, no unused `queue_store` parameter, direct `raw_ev.channel` reads, and shared `_row_to_oracle_event_message`.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^mssql-core]: `src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py` — MSSQL SQLSpec core helpers.
[^postgres-events]: `src/py/vertebra/extensions/sqlspec/adapters/postgres/events.py` — Postgres SQLSpec event backends.
[^oracle-events]: `src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py` — Oracle SQLSpec AQ event backends.
