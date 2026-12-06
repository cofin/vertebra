---
type: Task
id: "ch04-db-adapters:t28"
chapter_id: ch04-db-adapters
title: "Audit and cut Oracle notify and embeddings, BigQuery object tables, DataFusion"
description: "Audit oracle/notify.py, oracle/embeddings.py, bigquery/object_tables.py, and datafusion/*.py for R1-R5 debt."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/oracle/notify.py::AsyncOracleNotificationSource"
  - "src/py/vertebra/db/adapters/oracle/embeddings.py::OracleEmbeddingPushdown"
  - "src/py/vertebra/db/adapters/bigquery/object_tables.py::ObjectTableConfig"
  - "src/py/vertebra/db/adapters/datafusion/core.py::DataFusionCore"
files:
  - src/py/vertebra/db/adapters/oracle/notify.py
  - src/py/vertebra/db/adapters/oracle/embeddings.py
  - src/py/vertebra/db/adapters/bigquery/object_tables.py
  - src/py/vertebra/db/adapters/datafusion/core.py
  - src/py/vertebra/db/adapters/datafusion/config.py
  - src/py/vertebra/db/adapters/datafusion/driver.py
tests:
  - src/py/tests/unit/db/test_oracle_context_notify_and_queues.py
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py
estimated_loc: 200
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - audit
  - over-check
---

# Audit Oracle, BigQuery object tables, DataFusion

## Objective & Scope Boundary

The scout did not audit these files. Read them and cut internal over-checking, swallowed errors, twin copies, and dead private code. Class `equivalent` or internal `behavior_change` only. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/oracle/notify.py` in full.
- `src/py/vertebra/db/adapters/oracle/embeddings.py` in full.
- `src/py/vertebra/db/adapters/bigquery/object_tables.py` in full.
- `src/py/vertebra/db/adapters/datafusion/core.py` in full.
- `src/py/vertebra/db/adapters/datafusion/config.py` in full.
- `src/py/vertebra/db/adapters/datafusion/driver.py` in full.

## Contracts & Edge Cases

- Apply R1-R5 from the root spec: `isinstance`/`hasattr`/`getattr`-with-default/`callable` on values our code produces; `except Exception` or `suppress(Exception)` around our own code; identical Sync/Async no-I/O members (move to a private base); dead private helpers proven by `git grep -n -F`; module-level helpers used by one class (move onto the class).
- The chapter keep list in spec section 2.2 limits every cut. A cut that changes a public name, argument, return value, error, or fallback is not made; record it under the task's `verification_evidence` for a new register row.
- `datafusion/core.py` `getattr` calls on the third-party `datafusion` module stay.
- `bigquery/object_tables.py` `getattr(item, "last_modified", None)` reads third-party storage objects; keep unless the item type is ours.
- `*_sync`/`*_async` names in `object_tables.py` stay; `t36` owns renames.
- Share identical no-I/O members of the two Oracle notification sources through a private base.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Existing behavior | listed tests | Pass, with tests of deleted guards removed |
| Grep check | `git grep -nE 'except Exception|suppress\(Exception\)'` on the files | Only keep-list sites remain |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_oracle_context_notify_and_queues.py src/py/tests/unit/db/test_bigquery.py src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/oracle/notify.py src/py/vertebra/db/adapters/oracle/embeddings.py src/py/vertebra/db/adapters/bigquery/object_tables.py src/py/vertebra/db/adapters/datafusion/core.py src/py/vertebra/db/adapters/datafusion/config.py src/py/vertebra/db/adapters/datafusion/driver.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/oracle/notify.py src/py/vertebra/db/adapters/oracle/embeddings.py src/py/vertebra/db/adapters/bigquery/object_tables.py src/py/vertebra/db/adapters/datafusion/core.py src/py/vertebra/db/adapters/datafusion/config.py src/py/vertebra/db/adapters/datafusion/driver.py && uv run --no-sync mypy src/py/vertebra/db/adapters/oracle/notify.py src/py/vertebra/db/adapters/oracle/embeddings.py src/py/vertebra/db/adapters/bigquery/object_tables.py src/py/vertebra/db/adapters/datafusion/core.py src/py/vertebra/db/adapters/datafusion/config.py src/py/vertebra/db/adapters/datafusion/driver.py
```

## Acceptance Criteria

- Every remaining guard in the files is on user input, wire data, FFI, optional imports, or a keep-list item.
- Tests that only exercised deleted guards are deleted in the same commit.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
