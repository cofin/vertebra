---
type: Task
id: "ch04-db-adapters:t28"
chapter_id: ch04-db-adapters
title: "Cut probes, swallows, and dead helpers in Oracle notify/embeddings and DataFusion"
description: "Share _OracleNotificationSourceBase, drop client probes and normal-path suppress in oracle/notify.py, clean oracle/embeddings.py, and remove dead helpers/probes in datafusion/*.py."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch04-db-adapters:t10"
read_set:
  - "src/py/vertebra/db/adapters/oracle/notify.py"
  - "src/py/vertebra/db/adapters/oracle/embeddings.py"
  - "src/py/vertebra/db/adapters/datafusion/core.py"
  - "src/py/vertebra/db/adapters/datafusion/config.py"
  - "src/py/vertebra/db/adapters/datafusion/driver.py"
files:
  - src/py/vertebra/db/adapters/oracle/notify.py
  - src/py/vertebra/db/adapters/oracle/embeddings.py
  - src/py/vertebra/db/adapters/datafusion/core.py
  - src/py/vertebra/db/adapters/datafusion/config.py
  - src/py/vertebra/db/adapters/datafusion/driver.py
tests:
  - src/py/tests/unit/db/test_oracle_context_notify_and_queues.py
  - src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py
estimated_loc: 160
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: 22e46526
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: 22e46526
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - oracle
  - datafusion
  - over-check
---

# Cut probes, swallows, and dead helpers in Oracle notify/embeddings and DataFusion

## Objective & Scope Boundary

Apply concrete R1–R4 cuts to `oracle/notify.py`, `oracle/embeddings.py`, and `datafusion/{core,config,driver}.py`. `bigquery/object_tables.py` is clean (its third-party `store` probes stay intact) and excluded from this task. Class `equivalent` or internal `behavior_change`. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/oracle/notify.py:216,326,338-382,424-428,530,635,646-670`.
- `src/py/vertebra/db/adapters/oracle/embeddings.py:133,218`.
- `src/py/vertebra/db/adapters/datafusion/driver.py:157-160`, `datafusion/config.py:144,150`, and `datafusion/core.py:73-79,133-167`.

## Contracts & Edge Cases

- `oracle/notify.py`:
  - Call `self._driver.client.enqueue_notification` and `open_listener` directly at `:338-382` and `:646-670` (driver client is typed in `t10`).
  - Type `raw_frame: OracleNotification` at `:424-428`.
  - Remove `suppress(Exception)` on the normal `unsubscribe` path at `:216` and `:530`.
  - Extract `_OracleNotificationSourceBase[DriverT, ListenerT]` for identical no-I/O members of `SyncOracleNotificationSource` and `AsyncOracleNotificationSource`.
  - Delete `_ = (exc_type, exc_val, exc_tb)` at `:326` and `:635`.
- `oracle/embeddings.py`: delete `_ = task` (`:133`) and redundant `int(gen)` (`:218`).
- `datafusion/`:
  - `datafusion/driver.py:157-160`: delete dead `_coerce_arrow_table`.
  - `datafusion/config.py:144,150`: delete `_ = registry`.
  - `datafusion/core.py:73-79,133-167`: call `table.to_pyarrow()` directly on `ArrowCursor`; compute `target` once in `register_file_source`.
  - Keep `datafusion/core.py` `getattr` calls on the third-party `datafusion` module (keep list).

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Oracle notify | Sync and async notification source suites | Direct client calls, typed `OracleNotification`, shared `_OracleNotificationSourceBase` |
| DataFusion registration | `register_file_source` and `ArrowCursor` | Direct `table.to_pyarrow()`, single `target` computation, no dead `_coerce_arrow_table` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_oracle_context_notify_and_queues.py src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/oracle/notify.py src/py/vertebra/db/adapters/oracle/embeddings.py src/py/vertebra/db/adapters/datafusion/core.py src/py/vertebra/db/adapters/datafusion/config.py src/py/vertebra/db/adapters/datafusion/driver.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/oracle/notify.py src/py/vertebra/db/adapters/oracle/embeddings.py src/py/vertebra/db/adapters/datafusion/core.py src/py/vertebra/db/adapters/datafusion/config.py src/py/vertebra/db/adapters/datafusion/driver.py && uv run --no-sync mypy src/py/vertebra/db/adapters/oracle/notify.py src/py/vertebra/db/adapters/oracle/embeddings.py src/py/vertebra/db/adapters/datafusion/core.py src/py/vertebra/db/adapters/datafusion/config.py src/py/vertebra/db/adapters/datafusion/driver.py
```

## Acceptance Criteria

- `oracle/notify.py` defines `_OracleNotificationSourceBase`, calls `enqueue_notification`/`open_listener` directly, types `raw_frame: OracleNotification`, and drops normal-path `suppress(Exception)` on `unsubscribe`.
- `datafusion/driver.py` contains no `_coerce_arrow_table`, and `datafusion/core.py` calls `table.to_pyarrow()` directly.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
