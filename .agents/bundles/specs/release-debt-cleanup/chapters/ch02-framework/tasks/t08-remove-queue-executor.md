---
type: Task
id: "ch02-framework:t08"
chapter_id: ch02-framework
title: "Remove the SQL queue executor path (PA-05)"
description: "Delete the executor= constructor argument, the PostgreSQL, Oracle, and Spanner QueueExecutor protocols, every _executor branch, the executor-only row helpers, and the test doubles that drive them."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch02-framework:t07"
read_set:
  - "src/py/vertebra/framework/queues/postgres.py::PostgreSQLQueueBackend"
  - "src/py/vertebra/framework/queues/oracle.py::OracleQueueBackend"
  - "src/py/vertebra/framework/queues/spanner.py::SpannerQueueBackend"
  - "src/py/vertebra/framework/queues/_sql.py"
  - "src/py/vertebra/framework/queues/__init__.py"
  - "src/py/vertebra/framework/queues/backends.py"
files:
  - src/py/vertebra/framework/queues/postgres.py
  - src/py/vertebra/framework/queues/oracle.py
  - src/py/vertebra/framework/queues/spanner.py
  - src/py/vertebra/framework/queues/_sql.py
  - src/py/vertebra/framework/queues/__init__.py
  - src/py/vertebra/framework/queues/backends.py
  - src/py/tests/unit/framework/queue_test_doubles.py
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - docs/usage/queues-and-realtime.md
  - CHANGELOG.md
  - .agents/bundles/knowledge/domains/data/postgres-limitations.md
  - .agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md
tests:
  - src/py/tests/unit/framework/queue_test_doubles.py
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
estimated_loc: 1600
plan_revision: 1
plan_commit: 83450587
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
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register and requirements R1-R9"
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
tags:
  - framework
  - queues
  - dead-code
  - public-change
---

# Remove the SQL queue executor path (PA-05)

## Objective & Scope Boundary

Class `behavior_change`, public (PA-05). The raw-SQL executor path has no production caller; `git grep 'executor='` over `src/py/vertebra` and `docs` finds no queue hit [^scout-framework]. This task runs after `t07`, once the unblocked work through `t19` is complete, so the queue modules already carry the `t05`, `t06`, and `t18` changes. `queues/base.py` is still one module here; `t16` splits it later.

- Delete `PostgreSQLQueueExecutor`, `OracleQueueExecutor`, and `SpannerQueueExecutor` and their entries in each module `__all__`, `queues/__init__.py`, and `queues/backends.py`.
- Delete the `executor=` parameter and the `_executor` slot from `PostgreSQLQueueBackend`, `OracleQueueBackend`, and `SpannerQueueBackend`. Every method keeps only its native `_store` or `_sync_store` branch.
- Delete every `assert self._executor is not None`, `_claim_via_executor`, and the executor branch in the shared close in `queues/_sql.py`.
- Delete `rows_to_envelopes` and `rows_to_dlq_entries` from `queues/_sql.py` once no caller remains.
- Remove the executor doubles from `queue_test_doubles.py`, and the tests that only drive them, from `test_queue_backends_and_channels.py` and `db/test_spanner_queue_and_cdc.py`. Keep tests that drive native stores.
- Update the "over native stores or an executor" class docstrings and the backend-not-configured error messages.
- Remove any `executor=` or `*QueueExecutor` mention from `docs/usage/queues-and-realtime.md`.
- `CHANGELOG.md`: add one entry naming the removed `executor=` argument and the three `*QueueExecutor` protocols, and stating that the backends build their native stores from a DSN or driver config.
- Knowledge: in `postgres-limitations.md`, drop the `executor=` option and `PostgreSQLQueueExecutor` from the queue bullet, its source title, and its footnote. In `distributed-queues-and-email.md`, drop `executor=` from the `PostgreSQLQueueBackend` and `OracleQueueBackend` rows. Present tense only.
- R10 note: `src/py/tests/unit/db/test_spanner_queue_and_cdc.py` belongs to `ch10-tests-data`. This task deletes only its executor-driven tests, because their target is removed here.

## Bounded Read Manifest

- Files in `read_set`
- `git grep -n 'QueueExecutor\|executor=' -- src docs` before and after

## Contracts & Edge Cases

- A backend constructed with no DSN, store, or driver still raises the configuration error, without "or executor" in the message.
- `decode_entry_envelope` stays; `spanner.py` and the native path use it. `t09` changes its error handling.
- Lease and claim semantics of the native store path do not change.

## Test Matrix

| Case | Test |
| --- | --- |
| Native-store enqueue, claim, ack, nack, DLQ for each backend | remaining tests in `test_queue_backends_and_channels.py` |
| Spanner queue over native store | `test_spanner_queue_and_cdc.py` |
| Missing configuration raises | existing test, message updated |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/db/test_spanner_queue_and_cdc.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework src/py/tests/unit/db/test_spanner_queue_and_cdc.py
```

## Acceptance Criteria

- `git grep -n 'QueueExecutor\|_executor' -- src/py/vertebra/framework/queues` returns no hits.
- `queue_test_doubles.py` has no executor doubles.
- `git grep -n 'QueueExecutor\|executor=' -- docs .agents/bundles/knowledge/domains/data/postgres-limitations.md .agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md` returns no queue hit, and `CHANGELOG.md` has the PA-05 entry.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register and requirements R1-R9.
[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
