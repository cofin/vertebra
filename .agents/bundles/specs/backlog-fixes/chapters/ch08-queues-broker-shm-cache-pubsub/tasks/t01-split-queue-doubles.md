---
type: Task
id: "ch08:t01"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Split the queue test doubles module into focused RESP and store doubles (#512)"
description: "Refactor src/py/tests/unit/framework/_queue_doubles.py into _queue_resp_doubles.py and _queue_store_doubles.py while keeping _queue_doubles.py as a re-export barrel."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/tests/unit/framework/_queue_doubles.py:1-240"
  - "src/py/tests/unit/framework/_queue_doubles.py:605-660"
  - "src/py/tests/unit/framework/_queue_doubles.py:1070-1094"
files:
  - src/py/tests/unit/framework/_queue_doubles.py
  - src/py/tests/unit/framework/_queue_resp_doubles.py
  - src/py/tests/unit/framework/_queue_store_doubles.py
tests:
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/framework/test_queue_worker_and_scheduler.py
estimated_loc: 160
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: queue-doubles
    resource: "repo:src/py/tests/unit/framework/_queue_doubles.py"
    title: "Monolithic queue test doubles module"
tags:
  - queues
  - testing
  - refactor
  - issue-512
completed_at: 2026-12-16T21:16:17Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#512` by splitting the 1,094-line `src/py/tests/unit/framework/_queue_doubles.py` module into focused domain modules (`_queue_resp_doubles.py` and `_queue_store_doubles.py`) while keeping `_queue_doubles.py` as a clean re-export barrel so all existing test imports continue to work unchanged[^queue-doubles].

Scope boundaries:
- Do not change production queue modules or alter behavior of any test double.
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/tests/unit/framework/_queue_doubles.py:1-240` — `FakeRedisStreamClient` and `create_backend_by_url`[^queue-doubles]
- `src/py/tests/unit/framework/_queue_doubles.py:605-660` — `InMemoryAsyncNotificationSource` and `InMemoryRESPQueueStoreDriver`[^queue-doubles]
- `src/py/tests/unit/framework/_queue_doubles.py:1070-1094` — `InMemoryAsyncRESPQueueStoreDriver`[^queue-doubles]

## Contracts & Edge Cases

1. **`src/py/tests/unit/framework/_queue_resp_doubles.py`**: Move `FakeRedisStreamClient`, `InMemoryAsyncNotificationSource`, `InMemoryRESPQueueStoreDriver`, and `InMemoryAsyncRESPQueueStoreDriver` into this module with clean `__all__` exports.
2. **`src/py/tests/unit/framework/_queue_store_doubles.py`**: Move `StatefulAsyncQueueStore` and `create_backend_by_url` into this module with clean `__all__` exports.
3. **`src/py/tests/unit/framework/_queue_doubles.py`**: Replace inline definitions with explicit re-exports of all six symbols in `__all__` so existing callers (`test_queue_backends_and_channels.py`, `test_queue_task_api_and_di.py`, `test_queue_worker_and_scheduler.py`, `test_email_providers.py`, `extensions/litestar/test_queues.py`) remain compatible.
4. **Private helper visibility**: Move `_decode_json` / RESP script helpers used exclusively by `InMemoryRESPQueueStoreDriver` alongside it in `_queue_resp_doubles.py` without leaving dead imports in `_queue_doubles.py`.

## Test Matrix

- Verify all existing consumers pass without modification:
  - `src/py/tests/unit/framework/test_queue_backends_and_channels.py`
  - `src/py/tests/unit/framework/test_queue_worker_and_scheduler.py`
  - `src/py/tests/unit/framework/test_queue_task_api_and_di.py`
  - `src/py/tests/unit/framework/test_email_providers.py`
  - `src/py/tests/unit/extensions/litestar/test_queues.py`

## Verification

- `uv run --no-sync ruff check src/py/tests/unit/framework/_queue_doubles.py src/py/tests/unit/framework/_queue_resp_doubles.py src/py/tests/unit/framework/_queue_store_doubles.py`
- `uv run --no-sync mypy src/py/tests/unit/framework/_queue_doubles.py src/py/tests/unit/framework/_queue_resp_doubles.py src/py/tests/unit/framework/_queue_store_doubles.py`
- `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/framework/test_queue_worker_and_scheduler.py src/py/tests/unit/framework/test_queue_task_api_and_di.py src/py/tests/unit/framework/test_email_providers.py src/py/tests/unit/extensions/litestar/test_queues.py -q --tb=short`

## Acceptance Criteria

- `_queue_doubles.py` is reduced to a thin re-export barrel while RESP and store doubles live in `_queue_resp_doubles.py` and `_queue_store_doubles.py`.
- All five consuming test files, Ruff, and Mypy pass cleanly.
