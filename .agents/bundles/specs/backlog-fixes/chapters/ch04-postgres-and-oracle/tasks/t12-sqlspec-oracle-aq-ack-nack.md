---
type: Task
id: "ch04:t12"
chapter_id: ch04-postgres-and-oracle
title: "Implement transactional Oracle AQ ack and nack in SQLSpec events (#462)"
description: "Replace in-process _buffers append in OracleSyncEventsBackend.nack and OracleAsyncEventsBackend.nack with transactional AQ/table rollback or requeue semantics, and wire transactional ack()."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch04:t11"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py:562-587"
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py:620-705"
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py:734-757"
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py:870-950"
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py:964-1000"
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py:1016-1045"
  - "src/py/vertebra/db/adapters/oracle/notify.py:279-325"
  - "src/py/vertebra/db/adapters/oracle/notify.py:456-505"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py:1910-1968"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py
estimated_loc: 130
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: ora-events-sync
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py::OracleSyncEventsBackend.nack
    title: "Sync Oracle event backend ack and nack"
  - id: ora-events-async
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py::OracleAsyncEventsBackend.nack
    title: "Async Oracle event backend ack and nack"
tags:
  - sqlspec
  - oracle
  - aq
  - events
completed_at: 2026-12-16T02:13:19Z
blocked_reason: null
---

# Task ch04:t12 — Implement transactional Oracle AQ ack and nack in SQLSpec events (#462)

## Objective & Scope Boundary

Fix `OracleSyncEventsBackend`[^ora-events-sync] and `OracleAsyncEventsBackend`[^ora-events-async] `ack()` and `nack()` in `src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py`. Commit dequeued messages on `ack()` and roll back or requeue via Oracle AQ or table semantics on `nack()` instead of buffering in `self._buffers[channel]`. Covers code and tests for GitHub issue `#462` (limitation doc updates run in `ch12-packaging-and-docs`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py:562-587` (`publish`), `620-705` (`OracleSyncEventsBackend.dequeue`, `ack`, `nack`), and `734-757` (`_claim_table_row_sync`)
- `src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py:870-950` (`OracleAsyncEventsBackend.dequeue`, `ack`, `nack`), `964-1000` (`_claim_table_row_async`), and `1016-1045` (`_decode_aq_event`)
- `src/py/vertebra/db/adapters/oracle/notify.py:279-325` and `456-505` (`AsyncOracleNotificationSource` / `SyncOracleNotificationSource` `publish` / `publish_aq`)
- `src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py:1910-1968`

## Contracts & Edge Cases

- **Table-backed path** (when `_source is None`):
  - `ack(event_id)` updates `status = 'acked'` and commits.
  - `nack(event_id)` resets `status = 'pending'` (setting `available_at` backoff when configured) in the table and commits without re-incrementing `attempts` (`_claim_table_row_sync` at line 747 and `_claim_table_row_async` at line 977 already execute `attempts = attempts + 1` on claim). Never store the unacked message in in-process `self._buffers[channel]`, so another consumer or worker can claim it.
- **AQ / TxEventQ `_source` path**:
  - `SyncOracleNotificationSource` and `AsyncOracleNotificationSource` expose `publish`, `publish_aq`, and `listen` (while `SyncOracleDriver` / `AsyncOracleDriver` expose `publish_notification` / `commit` / `rollback`).
  - `ack(event_id)` removes the message from `_unacked` and commits the active AQ dequeue session when transactional dequeue is attached.
  - `nack(event_id)` rolls back the active AQ dequeue session when transactional, or re-enqueues the message through `_source.publish(channel, encoded)` / `_source.publish_aq(...)` (preserving `attempts + 1` in the AQ frame envelope and decoding it in `_decode_aq_event`) instead of appending to `self._buffers`.
  - Unknown `event_id` on `ack()` / `nack()` remains an idempotent no-op.
- Remove the `_buffers` fallback from `nack()`.

## Test Matrix

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py` with `@pytest.mark.parametrize("is_async", [False, True])` tests:
  - Table-backed `ack()` updates row status to `'acked'` and commits; `nack()` restores row status to `'pending'` in the database without keeping it in `_buffers` and without double-incrementing `attempts`.
  - AQ-backed `ack()` commits when a transactional AQ session is attached and `nack()` rolls back or re-enqueues via `_source.publish` / `_source.publish_aq` with incremented `attempts` preserved across decode so a second consumer observes redelivery.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py -q --tb=short
```

## Acceptance Criteria

- Issue `#462` code and test criteria pass: Oracle AQ and table-backed `ack()` and `nack()` commit and roll back/requeue transactionally across sync and async backends.
- `ruff`, `mypy`, and `test_oracle.py` pass with zero errors.
